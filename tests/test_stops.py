"""End feeds after a number of events or at a time, whichever comes first."""

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from pydantic import BaseModel

from croncierge import Batch, Croncierge, Feed, FeedType, Message
from croncierge._producers import check
from croncierge.definitions import Definition
from croncierge.events import FeedEvent, Published
from croncierge.feeds import NamedEvent
from croncierge.messages import MESSAGE_EVENT
from croncierge.sqlite import SQLiteStore

NOW = datetime(2026, 1, 1, tzinfo=UTC)


def pypi(name: str, **settings: Any) -> Definition:
    config = {"package": "fastmcp"}
    return Definition.create(name, type="pypi", config=config, now=NOW, **settings)


@pytest.fixture
def store(tmp_path):
    return SQLiteStore(tmp_path / "stops.db")


def record(store, name, *keys, now=NOW):
    feed = store.get(name)
    items = {
        key: FeedEvent.wrap(name, NamedEvent(MESSAGE_EVENT, Published(message=key)))
        for key in keys
    }
    position = store.position(feed)
    return store.record(feed, items, previous=position, position="next", now=now)


def messages(store, name, now=NOW):
    events = store.history(name, now=now).events
    return [event.data.payload["message"] for event in events]


def test_count_ends_the_feed_and_drops_the_rest_of_the_batch(store):
    store.create(pypi("next", stop_after_events=2))
    assert record(store, "next", "a")
    # A repeated item is not a new event.
    assert record(store, "next", "a")
    assert not store.get("next").completed_at
    assert record(store, "next", "b", "c")
    assert store.get("next").completed_at == NOW
    assert messages(store, "next") == ["a", "b"]
    assert not record(store, "next", "d")
    # The source is free again while the finished feed keeps its history.
    store.create(pypi("again"))


def test_count_outlives_expired_events_and_can_be_set_later(store):
    feed = store.create(pypi("next", retention="1m"))
    record(store, "next", "a", "b")
    later = NOW + timedelta(hours=1)
    store.tick(later)
    # Two were already sent, so a lower limit ends the feed at its next event.
    store.replace(feed, feed.update(stop_after_events=1, now=later))
    assert not store.get("next").completed_at
    assert record(store, "next", "c", now=later)
    assert store.get("next").completed_at == later


@pytest.mark.parametrize("paused", [False, True])
def test_end_time_completes_the_feed_quietly(store, paused):
    feed = pypi("month", until="in 30d")
    end = NOW + timedelta(days=30)
    store.create(feed)
    store.replace(feed, feed.update(paused=paused, now=NOW))
    assert store.tick(NOW) == (0, end)
    # A check that finishes too late cannot add an event.
    assert not record(store, "month", "late", now=end)
    count, _ = store.tick(end)
    assert count == 1 and store.get("month").completed_at == end
    assert messages(store, "month", end) == []


def test_end_time_can_move(store):
    feed = store.create(pypi("month", until="in 1d"))
    store.replace(feed, feed.update(until="in 9d", now=NOW))
    assert store.tick(NOW + timedelta(days=2)) == (0, NOW + timedelta(days=9))


@pytest.mark.parametrize(
    ("kind", "stops"),
    [
        ("pypi", {"until": "2020-01-01T00:00:00Z"}),
        ("pypi", {"until": "2030-01-01T00:00:00"}),
        ("pypi", {"stop_after_events": 0}),
        ("topic", {"stop_after_events": 1}),
        ("clock", {"until": "in 1d"}),
    ],
)
def test_rejects_unusable_stops(kind: str, stops: dict[str, Any]):
    configs = {"pypi": {"package": "fastmcp"}, "clock": {"when": "every 1h"}}
    config: dict[str, Any] = dict(configs.get(kind, {}))
    with pytest.raises(ValueError):
        Definition.create("feed", type=kind, config=config, now=NOW, **stops)


class NoSettings(BaseModel):
    """Count upwards."""


class OwnUntil(BaseModel):
    """Count to a number of its own."""

    until: int = 3


class Counter(Feed):
    async def poll(self, cursor):
        number = int(cursor or 0) + 1
        return Batch(
            str(number), {str(number): Message(topic="n", message=str(number))}
        )


KINDS = [
    FeedType("count", NoSettings, lambda _: Counter("count", every=0.01)),
    FeedType("own", OwnUntil, lambda _: Counter("own", every=0.01)),
]


async def test_running_feeds_stop_at_either_condition(tmp_path):
    path = tmp_path / "running.db"
    server = Croncierge(path, feed_types=KINDS, scheduler="local")
    async with asyncio.timeout(10), Client(server) as client:
        tools = {tool.name: tool.input_schema for tool in await client.list_tools()}
        stops = {"stop_after_events", "until"}
        assert stops <= tools["create_count_feed"]["properties"].keys()
        assert stops <= tools["create_pypi_feed"]["properties"].keys()
        for name in ("create_topic", "create_clock", "create_own_feed"):
            assert "stop_after_events" not in tools[name]["properties"]

        result = await client.call_tool(
            "create_count_feed",
            {"name": "three", "stop_after_events": 3, "until": "in 1h"},
        )
        assert result.structured_content["stop_after_events"] == 3
        await client.call_tool("create_count_feed", {"name": "soon", "until": "in 1s"})
        for name in ("three", "soon"):
            while True:
                try:
                    if (await server.get_feed(name)).status == "completed":
                        break
                except ToolError:
                    pytest.fail("A feed with events must keep its history.")
                await asyncio.sleep(0.01)
        own = await client.call_tool("create_own_feed", {"name": "own", "until": 5})
        assert own.structured_content["config"] == {"until": 5}
        with pytest.raises(ToolError, match="inside config"):
            await client.call_tool("update_feed", {"name": "own", "until": "in 1h"})
    store = SQLiteStore(path)
    assert messages(store, "three", datetime.now(UTC)) == ["1", "2", "3"]
    assert messages(store, "soon", datetime.now(UTC))


async def test_worker_check_ends_the_feed(store):
    feed = Definition.create(
        "one",
        type="count",
        stop_after_events=1,
        now=NOW,
        models={"count": NoSettings},
    )
    store.create(feed)
    store.schedule_polls([(feed, 60)])
    assert await check(store, feed, None, feed_types=KINDS)
    assert store.get("one").completed_at and store.registered_polls() == []
