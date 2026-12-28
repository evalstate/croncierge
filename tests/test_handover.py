"""Clocks and monitors pass their events to FastMCP, and Croncierge keeps none."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from fastmcp import Client
from support import Message, build_server

from croncierge import Batch, Channel, Clocks, monitor
from croncierge.definitions import Definition
from croncierge.events import Event
from croncierge.sqlite import SQLiteStore

NOW = datetime(2026, 1, 1, tzinfo=UTC)


async def events(server, plugin, name, count, **page):
    async with asyncio.timeout(5):
        while True:
            history = await server.list_events(plugin, name, **page)
            if len(history.events) >= count:
                return history
            await asyncio.sleep(0.01)


async def test_a_server_hands_over_what_was_sent_while_it_was_off(tmp_path):
    store = SQLiteStore(tmp_path / "broker.db")
    feed = store.create(
        Definition.create("fast", type="pypi", config={"package": "x"}, now=NOW)
    )
    for number in ("1", "2"):
        item = Event(name="fast", type="pypi.release", payload={"version": number})
        assert store.record(
            feed,
            {number: item},
            previous=store.position(feed),
            position=number,
            now=datetime.now(UTC),
        )
    assert store.waiting()
    server = build_server(tmp_path / "broker.db", scheduler="dagster")
    async with Client(server):
        history = await events(server, "code-monitors", "fast", 2)
        assert [e.data.payload["version"] for e in history.events] == ["1", "2"]
        assert not store.waiting()
        assert not store.recent(now=datetime.now(UTC), limit=10)


async def test_recent_events_have_pages_and_belong_to_one_clock(tmp_path):
    server = build_server(tmp_path / "broker.db", scheduler="local")
    async with Client(server):
        await server.get_plugin(Clocks).create_clock("tick", "every 1s")
        first = await events(server, "clocks", "tick", 1, limit=1)
        if first.next_cursor is None:
            await events(server, "clocks", "tick", 2)
            first = await server.list_events("clocks", "tick", limit=1)
        assert len(first.events) == 1 and first.next_cursor
        rest = await server.list_events("clocks", "tick", after=first.next_cursor)
        assert first.events[0].event_id not in {e.event_id for e in rest.events}
        assert rest.events and rest.next_cursor is None

        # Someone else can take the name without inheriting its events.
        await server.get_plugin(Clocks).delete_clock("tick")
        await server.get_plugin(Clocks).create_clock("tick", "in 1h")
        assert not (await server.list_events("clocks", "tick")).events
        with pytest.raises(ValueError, match="Use a cursor"):
            await server.list_events("clocks", "tick", after=first.next_cursor)


async def test_activity_pages_through_saved_and_passing_events(tmp_path):
    @monitor("numbers", every=0.02, model=Message)
    async def numbers(cursor):
        number = int(cursor or 0) + 1
        if number > 4:
            return None
        event = Message(topic="numbers", message=f"n{number}")
        return Batch(str(number), {str(number): event})

    server = build_server(
        tmp_path / "broker.db",
        items=[numbers, Channel("general")],
        scheduler="local",
    )

    async def show(**arguments):
        async with Client(server) as client:
            result = await client.call_tool("show_activity", arguments)
        return result.structured_content

    async with Client(server) as client:
        for number in range(3):
            await client.call_tool(
                "post", {"channel": "general", "message": f"m{number}", "from": "ada"}
            )
            await events(server, "code-monitors", "numbers", number + 1)
        await events(server, "code-monitors", "numbers", 4)

        whole = (await show())["events"]
        assert {e["summary"] for e in whole} == {
            *("m0", "m1", "m2"),
            *("n1", "n2", "n3", "n4"),
        }
        times = [datetime.fromisoformat(e["timestamp"]) for e in whole]
        assert times == sorted(times, reverse=True)

        paged, older = [], None
        while True:
            page = await show(limit=2, **({"before": older} if older else {}))
            paged += page["events"]
            if (older := page["older"]) is None:
                break
        assert paged == whole

        one = await show(event_id=whole[0]["event_id"])
        assert [e["event_id"] for e in one["events"]] == [whole[0]["event_id"]]
        only = await show(plugin="code-monitors", name="numbers")
        assert [e["summary"] for e in only["events"]] == ["n4", "n3", "n2", "n1"]
        assert {e["group"] for e in only["events"]} == {"code-monitors"}


def test_a_monitor_that_ended_is_listed_for_a_day(tmp_path):
    store = SQLiteStore(tmp_path / "broker.db")
    feed = store.create(
        Definition.create(
            "once", type="pypi", config={"package": "x"}, stop_n=1, now=NOW
        )
    )
    item = Event(name="once", type="pypi.release", payload={"version": "1"})
    assert store.record(feed, {"1": item}, previous=None, position="1", now=NOW)
    assert store.tick(NOW) == (0, NOW + timedelta(days=1))
    assert [feed.name for feed in store.list_feeds()] == ["once"]
    assert store.tick(NOW + timedelta(days=1)) == (0, None)
    assert not store.list_feeds()
