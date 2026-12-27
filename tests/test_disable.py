"""Turn off each built-in amenity."""

import asyncio
from datetime import timedelta

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import EventsClientExtension, list_events, poll_events_mcp
from pydantic import BaseModel
from support import EVENT_NAMES, skip_ahead
from test_amenities import call, sent, store, until  # noqa: F401
from test_postgres import dsn  # noqa: F401

from croncierge import Clock, Croncierge, Feed, FeedType
from croncierge._builtin import AMENITIES
from croncierge.broker import datetime as real_datetime

OWNED = {
    "activity": ({"show_activity"}, set()),
    "clocks": ({"create_clock"}, {"clock.fired"}),
    "feeds": (
        {
            "create_pypi_feed",
            "create_npm_feed",
            "create_github_feed",
            "create_incident_feed",
            "create_earthquake_feed",
            "create_weather_feed",
        },
        set(),
    ),
    "messages": (
        {"create_channel", "post", "reply", "read_board", "read_channel"},
        {"message.published"},
    ),
    "tasks": (
        {"create_task", "claim_task", "list_tasks"},
        {"task.available", "task.blocked", "task.finished", "task.lease_ending"},
    ),
}


def connect(server):
    return Client(server, extensions=[EventsClientExtension()])


async def surface(server):
    async with connect(server) as client:
        tools = {tool.name for tool in await client.list_tools()}
        return tools, {event.name for event in await list_events(client)}


@pytest.mark.parametrize("name", AMENITIES)
async def test_one_amenity_leaves_with_its_tools_and_events(tmp_path, name):
    tools, events = await surface(Croncierge(tmp_path / "all.db"))
    remaining, advertised = await surface(
        Croncierge(tmp_path / "some.db", disable=[name])
    )
    owned_tools, owned_events = OWNED[name]
    assert owned_tools <= tools - remaining
    assert events - advertised == owned_events
    others = set().union(*(OWNED[other][0] for other in OWNED if other != name))
    assert others <= remaining


async def test_only_an_alarm_clock(tmp_path):
    off = ["activity", "feeds", "messages", "tasks"]
    server = Croncierge(tmp_path / "b.db", disable=off)
    tools, events = await surface(server)
    assert events == {"feed.event", "clock.fired"}
    assert tools == {
        "create_clock",
        "create_aggregate",
        "list_feeds",
        "get_feed",
        "update_feed",
        "delete_feed",
        "list_events",
        "delete_event",
    }
    for missing in ("create_ai_feed", "create_pypi_feed", "read_board", "claim_task"):
        assert missing not in (server.instructions or "")
    assert "create_clock" in (server.instructions or "")


async def test_clocks_wait_while_turned_off(store, monkeypatch):  # noqa: F811
    def server(**options):
        return connect(
            Croncierge(store=store(), catalog=False, scheduler="local", **options)
        )

    async with server() as client:
        await call(client, "create_clock", name="soon", when="in 60s", note="Look")
        await call(client, "create_clock", name="other", when="in 60m")
    skip(monkeypatch, timedelta(minutes=2))
    async with server(disable=["clocks"]) as client:
        ticks = count_ticks(client, monkeypatch)
        await asyncio.sleep(0.5)
        # An overdue clock must not keep the server busy.
        assert len(ticks) < 5
        details = await call(client, "get_feed", name="soon")
        assert details["status"] == "unavailable"
        assert (details["next_at"], details["upcoming"]) == (None, [])
        assert await sent(client, "soon") == []
        with pytest.raises(ToolError, match="Unknown feed type"):
            await call(client, "update_feed", name="soon", config={"when": "in 5m"})
    async with server() as client:
        await until(lambda: sent(client, "soon"), ["clock.fired"])
        assert await sent(client, "other") == []


def skip(monkeypatch, delay):
    """Move the broker's clock, along with the one amenities use."""

    class Later(real_datetime):
        @classmethod
        def now(cls, tz=None):
            return super().now(tz) + delay

    skip_ahead(monkeypatch, delay)
    monkeypatch.setattr("croncierge.runtime.datetime", Later)


def count_ticks(client, monkeypatch):
    ticks = []
    saved = client.transport.server._broker.store
    tick = saved.tick

    def counted(now, **options):
        ticks.append(now)
        return tick(now, **options)

    monkeypatch.setattr(saved, "tick", counted)
    return ticks


async def test_clocks_have_their_own_event_type(tmp_path):
    server = Croncierge(tmp_path / "b.db", catalog=False, scheduler="local")
    async with connect(server) as client:
        filters = {"one": {"clock": "a"}, "every": {}}
        cursors = {
            name: (await poll_events_mcp(client, "clock.fired", options)).cursor
            for name, options in filters.items()
        }
        for name in ("a", "b"):
            await call(client, "create_clock", name=name, when="in 1s", note=name * 2)

        async def notes(name):
            batch = await poll_events_mcp(
                client, "clock.fired", filters[name], cursor=cursors[name]
            )
            return sorted((e.data["clock"], e.data["note"]) for e in batch.events)

        await until(lambda: notes("every"), [("a", "aa"), ("b", "bb")])
        assert await notes("one") == [("a", "aa")]


async def test_operator_feed_types_stay_with_feeds_off(tmp_path):
    class Settings(BaseModel):
        """Watch the ticket queue."""

    kinds = [
        FeedType(name=name, config_model=Settings, build=lambda _: Feed("x", every=9))
        for name in ("tickets", "ai")
    ]
    server = Croncierge(
        tmp_path / "b.db", feed_types=kinds, disable=["feeds"], scheduler="local"
    )
    tools, _ = await surface(server)
    assert {"create_tickets_feed", "create_ai_feed"} <= tools
    assert "create_pypi_feed" not in tools


async def test_catalog_false_is_the_same_as_disabling_feeds(tmp_path):
    old = await surface(Croncierge(tmp_path / "a.db", catalog=False))
    assert old == await surface(Croncierge(tmp_path / "b.db", disable=["feeds"]))


def test_a_clock_cannot_be_declared_with_clocks_off(tmp_path):
    with pytest.raises(ValueError, match="clocks turned off"):
        Croncierge(
            tmp_path / "b.db",
            feeds=[Clock("daily", when="every 1h")],
            disable=["clocks"],
        )


def test_every_amenity_and_event_is_covered():
    assert OWNED.keys() == AMENITIES.keys()
    owned = set().union(*(events for _, events in OWNED.values()))
    assert owned | {"feed.event"} == set(EVENT_NAMES)
