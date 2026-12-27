"""End feeds after a number of events or at a time, whichever comes first."""

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from pydantic import BaseModel
from support import build_server

from croncierge import Batch, Clock, Message, Monitor, MonitorType
from croncierge._producers import check
from croncierge.definitions import Definition
from croncierge.events import Event, Published
from croncierge.messages import MESSAGE_EVENT
from croncierge.monitors import NamedEvent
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
        key: Event.wrap(name, NamedEvent(MESSAGE_EVENT, Published(message=key)))
        for key in keys
    }
    position = store.position(feed)
    return store.record(feed, items, previous=position, position="next", now=now)


def messages(store, name, now=NOW):
    events = store.history(name, now=now).events
    return [event.data.payload["message"] for event in events]


def test_count_ends_the_feed_and_drops_the_rest_of_the_batch(store):
    store.create(pypi("next", stop_n=2))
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
    store.replace(feed, feed.update(stop_n=1, now=later))
    assert not store.get("next").completed_at
    assert record(store, "next", "c", now=later)
    assert store.get("next").completed_at == later


@pytest.mark.parametrize("paused", [False, True])
def test_end_time_completes_the_feed_quietly(store, paused):
    feed = pypi("month", stop_at="in 30d")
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
    feed = store.create(pypi("month", stop_at="in 1d"))
    store.replace(feed, feed.update(stop_at="in 9d", now=NOW))
    assert store.tick(NOW + timedelta(days=2)) == (0, NOW + timedelta(days=9))


def test_clocks_still_accept_until(tmp_path):
    config = {"when": "every 5m", "until": "in 1h"}
    feed = Definition.create("pulse", type="clock", config=config, now=NOW)
    assert feed.config["stop_at"] == "in 1h" and "until" not in feed.config
    assert feed.clock and feed.clock.rule.until == NOW + timedelta(hours=1)
    # A clock saved under the old name loads, and either name edits it.
    body = feed.model_dump(mode="json")
    body["config"]["until"] = body["config"].pop("stop_at")
    assert Definition.model_validate(body) == feed
    for name in ("until", "stop_at"):
        later = feed.update(config={name: "in 2h"}, now=NOW)
        assert later.clock and later.clock.rule.until == NOW + timedelta(hours=2)
    with pytest.raises(ValueError, match="old name"):
        Clock("pulse", when="every 5m", stop_at="in 1h", until="in 1h")
    server = build_server(
        tmp_path / "clock.db", items=[Clock("pulse", when="every 5m", until="in 1h")]
    )
    assert server._broker.store.get("pulse").config["stop_at"] == "in 1h"


@pytest.mark.parametrize(
    ("kind", "stops"),
    [
        ("pypi", {"stop_at": "2020-01-01T00:00:00Z"}),
        ("pypi", {"stop_at": "2030-01-01T00:00:00"}),
        ("pypi", {"stop_n": 0}),
        ("channel", {"stop_n": 1}),
        ("clock", {"stop_at": "in 1d"}),
    ],
)
def test_rejects_unusable_stops(kind: str, stops: dict[str, Any]):
    configs = {"pypi": {"package": "fastmcp"}, "clock": {"when": "every 1h"}}
    config: dict[str, Any] = dict(configs.get(kind, {}))
    with pytest.raises(ValueError):
        Definition.create("feed", type=kind, config=config, now=NOW, **stops)


class NoSettings(BaseModel):
    """Count upwards."""


class OwnStop(BaseModel):
    """Count to a number of its own."""

    stop_at: int = 3


class Counter(Monitor):
    async def poll(self, cursor):
        number = int(cursor or 0) + 1
        return Batch(
            str(number), {str(number): Message(topic="n", message=str(number))}
        )


KINDS = [
    MonitorType("count", NoSettings, lambda _: Counter("count", every=0.01)),
    MonitorType("own", OwnStop, lambda _: Counter("own", every=0.01)),
]


async def test_running_feeds_stop_at_either_condition(tmp_path):
    path = tmp_path / "running.db"
    server = build_server(path, types=KINDS, scheduler="local")
    async with asyncio.timeout(10), Client(server) as client:
        tools = {tool.name: tool.input_schema for tool in await client.list_tools()}
        stops = {"stop_n", "stop_at"}
        assert stops <= tools["create_count_monitor"]["properties"].keys()
        assert stops <= tools["create_pypi_monitor"]["properties"].keys()
        for name in ("create_channel", "create_clock", "create_own_monitor"):
            assert "stop_n" not in tools[name]["properties"]

        result = await client.call_tool(
            "create_count_monitor",
            {"name": "three", "stop_n": 3, "stop_at": "in 1h"},
        )
        assert result.structured_content["stop_n"] == 3
        await client.call_tool(
            "create_count_monitor", {"name": "soon", "stop_at": "in 1s"}
        )
        for name in ("three", "soon"):
            while True:
                try:
                    if (await server.get_monitor(name)).status == "completed":
                        break
                except ToolError:
                    pytest.fail("A feed with events must keep its history.")
                await asyncio.sleep(0.01)
        own = await client.call_tool(
            "create_own_monitor", {"name": "own", "stop_at": 5}
        )
        assert own.structured_content["config"] == {"stop_at": 5}
        with pytest.raises(ToolError, match="inside config"):
            await client.call_tool(
                "update_monitor", {"name": "own", "stop_at": "in 1h"}
            )
    store = SQLiteStore(path)
    assert messages(store, "three", datetime.now(UTC)) == ["1", "2", "3"]
    assert messages(store, "soon", datetime.now(UTC))


async def test_worker_check_ends_the_feed(store):
    feed = Definition.create(
        "one",
        type="count",
        stop_n=1,
        now=NOW,
        models={"count": NoSettings},
    )
    store.create(feed)
    store.schedule_polls([(feed, 60)])
    assert await check(store, feed, None, monitor_types=KINDS)
    assert store.get("one").completed_at and store.registered_polls() == []
