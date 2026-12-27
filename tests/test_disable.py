"""Turn off each built-in amenity."""

import asyncio
from datetime import timedelta

import pytest
from fastmcp import Client
from fastmcp_events import EventsClientExtension, list_events, poll_events_mcp
from support import EVENT_NAMES, build_server, skip_ahead
from test_amenities import call, sent, store, until  # noqa: F401
from test_postgres import dsn  # noqa: F401

from croncierge import (
    Clock,
    Clocks,
    Croncierge,
    Messages,
    Tasks,
)
from croncierge._ai import installed
from croncierge._builtin import AMENITIES
from croncierge.broker import datetime as real_datetime

OWNED = {
    "activity": ({"show_activity"}, set()),
    "clocks": (
        {
            "create_clock",
            "list_clocks",
            "get_clock",
            "update_clock",
            "delete_clock",
        },
        {"clocks"},
    ),
    "messages": (
        {
            "create_channel",
            "post",
            "reply",
            "read_board",
            "read_channel",
            "update_channel",
            "delete_channel",
        },
        {"messages"},
    ),
    "pings": ({"send_ping"}, {"pings"}),
    "tasks": (
        {"create_task", "claim_task", "list_tasks", "delete_board"},
        {"tasks"},
    ),
    "web-monitors": (
        {"create_pypi_monitor", "create_json_monitor", "list_monitors"}
        | {"get_monitor", "update_monitor", "delete_monitor"}
        | (
            {"create_decision_monitor", "create_agent_monitor"}
            if installed()
            else set()
        ),
        {"web-monitors"},
    ),
}


def without(*names):
    return [build() for name, build in AMENITIES.items() if name not in names]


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
        build_server(tmp_path / "some.db", off=[name])
    )
    owned_tools, owned_events = OWNED[name]
    assert owned_tools <= tools - remaining
    assert events - advertised == owned_events
    others = set().union(*(OWNED[other][0] for other in OWNED if other != name))
    assert others <= remaining


async def test_only_an_alarm_clock(tmp_path):
    server = Croncierge(tmp_path / "b.db", amenities=[Clocks()])
    tools, events = await surface(server)
    assert events == {"clocks"}
    assert tools == {
        "create_clock",
        "list_clocks",
        "get_clock",
        "update_clock",
        "delete_clock",
        "list_events",
        "delete_event",
    }
    for missing in (
        "create_agent_monitor",
        "create_pypi_monitor",
        "read_board",
        "claim_task",
    ):
        assert missing not in (server.instructions or "")
    assert "create_clock" in (server.instructions or "")


async def test_clocks_wait_while_turned_off(store, monkeypatch):  # noqa: F811
    def server(**options):
        return connect(
            build_server(
                store=store(),
                scheduler="local",
                **{"off": ["web-monitors"], **options},
            )
        )

    async with server() as client:
        await call(client, "create_clock", name="soon", when="in 60s", note="Look")
        await call(client, "create_clock", name="other", when="in 60m")
    skip(monkeypatch, timedelta(minutes=2))
    async with server(off=["clocks", "web-monitors"]) as client:
        ticks = count_ticks(client, monkeypatch)
        await asyncio.sleep(0.5)
        # An overdue clock must not keep the server busy.
        assert len(ticks) < 5
        details = await client.transport.server.get_clock("soon")
        assert (details.status, details.next_at) == ("unavailable", None)
        assert details.upcoming == []
        assert (await details.list_events()).events == []
        with pytest.raises(ValueError, match="Unknown type"):
            await details.update(config={"when": "in 5m"})
    async with server() as client:

        async def fired(name):
            history = await call(client, "list_events", amenity="clocks", name=name)
            return [event["data"]["type"] for event in history["events"]]

        await until(lambda: fired("soon"), ["clock.fired"])
        assert await fired("other") == []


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


async def test_a_clock_subscription_lists_clocks_by_name(tmp_path):
    server = build_server(tmp_path / "b.db", off=["web-monitors"], scheduler="local")
    async with connect(server) as client:
        filters = {"one": {"clocks": ["a"]}, "every": {"all": True}}
        cursors = {
            name: (await poll_events_mcp(client, "clocks", options)).cursor
            for name, options in filters.items()
        }
        for name in ("a", "b"):
            await call(client, "create_clock", name=name, when="in 1s", note=name * 2)

        async def notes(name):
            batch = await poll_events_mcp(
                client, "clocks", filters[name], cursor=cursors[name]
            )
            return sorted(
                (e.data["name"], e.data["payload"]["note"]) for e in batch.events
            )

        await until(lambda: notes("every"), [("a", "aa"), ("b", "bb")])
        assert await notes("one") == [("a", "aa")]


def test_a_clock_cannot_be_declared_with_clocks_off(tmp_path):
    with pytest.raises(ValueError, match="clocks turned off"):
        Croncierge(
            tmp_path / "b.db",
            amenities=[Messages(), Tasks()],
        ).add_clock(Clock("daily", when="every 1h"))


def test_every_amenity_and_event_is_covered():
    assert OWNED.keys() == AMENITIES.keys()
    owned = set().union(*(events for _, events in OWNED.values()))
    assert owned == set(EVENT_NAMES)
