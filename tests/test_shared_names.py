"""Channels, task boards and clocks can have the same name."""

import json
import os
from datetime import UTC, datetime, timedelta

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import EventsClientExtension, poll_events_mcp
from support import build_server
from test_postgres import dsn  # noqa: F401

from croncierge import Channel, Clock, PostgresStore, SQLiteStore
from croncierge.definitions import Definition


@pytest.fixture(params=["sqlite", "postgres"])
def store(request, tmp_path):
    """Open the same database again on every call."""
    if request.param == "sqlite":
        return lambda: SQLiteStore(tmp_path / "broker.db")
    if not os.getenv("CRONCIERGE_TEST_POSTGRES"):
        pytest.skip("Set CRONCIERGE_TEST_POSTGRES for PostgreSQL integration tests.")
    address = request.getfixturevalue("dsn")
    return lambda: PostgresStore(address)


def connect(store, **options):
    options.setdefault("off", ["web-monitors"])
    server = build_server(store=store(), scheduler="local", **options)
    return Client(server, extensions=[EventsClientExtension()])


async def call(client, tool, **arguments):
    arguments = {name.rstrip("_"): value for name, value in arguments.items()}
    content = (await client.call_tool(tool, arguments)).structured_content
    return content["result"] if content.keys() == {"result"} else content


async def use_everywhere(client, name="builds"):
    await call(client, "post", channel=name, message="Red", from_="ci")
    await call(client, "create_task", board=name, title="Fix it", from_="ci")
    await call(client, "create_clock", name=name, when="in 1h", note="Check")


async def amenities(client, name="builds"):
    """Each amenity that uses a name."""
    shown = await call(client, "show_activity")
    return sorted(each["group"] for each in shown["names"] if each["name"] == name)


@pytest.mark.parametrize("first", ["channel", "clock", "tasks"])
async def test_a_name_works_for_each_kind_in_any_order(store, first):
    async with connect(store) as client:
        if first == "clock":
            await call(client, "create_clock", name="builds", when="in 1h")
            await call(client, "post", channel="builds", message="Red", from_="ci")
            await call(client, "create_task", board="builds", title="Fix", from_="ci")
        elif first == "tasks":
            await call(client, "create_task", board="builds", title="Fix", from_="ci")
            await call(client, "create_channel", name="builds")
            await call(client, "create_clock", name="builds", when="in 1h")
        else:
            await use_everywhere(client)
        assert await amenities(client) == ["clocks", "messages", "tasks"]
        with pytest.raises(ToolError, match="already exists"):
            await call(client, "create_clock", name="builds", when="in 1h")
    # Saved feeds still belong to the same amenities after a restart.
    async with connect(store) as client:
        await call(client, "post", channel="builds", message="Green", from_="ci")
        await call(client, "create_task", board="builds", title="More", from_="ci")
        assert await amenities(client) == ["clocks", "messages", "tasks"]


async def test_each_tool_finds_the_name_in_its_own_amenity(store):
    async with connect(store) as client:
        await use_everywhere(client)
        clock = await call(client, "get_clock", name="builds")
        assert (clock["config"]["note"], clock["type"]) == ("Check", "clock")
        assert clock["subscription"] == {
            "name": "clocks",
            "arguments": {"clocks": ["builds"]},
        }
        paused = await call(client, "update_clock", name="builds", paused=True)
        assert paused["status"] == "paused"
        await call(client, "post", channel="builds", message="Still open", from_="ci")
        history = {
            amenity: await call(client, "list_events", amenity=amenity, name="builds")
            for amenity in ("messages", "tasks", "clocks")
        }
        assert {k: len(v["events"]) for k, v in history.items()} == {
            "messages": 2,
            "tasks": 1,
            "clocks": 0,
        }
        with pytest.raises(ToolError, match="No clock is named 'other'"):
            await call(client, "get_clock", name="other")
        with pytest.raises(ToolError, match="Nothing in tasks is named 'other'"):
            await call(client, "list_events", amenity="tasks", name="other")


async def test_deleting_one_keeps_the_others(store):
    async with connect(store) as client:
        await use_everywhere(client)
        assert await call(client, "delete_clock", name="builds") is True
        assert await call(client, "delete_clock", name="builds") is False
        assert len((await call(client, "read_board"))["threads"]) == 1
        assert len(await call(client, "list_tasks", board="builds")) == 1
        where = {"amenity": "messages", "name": "builds"}
        [message] = (await call(client, "list_events", **where))["events"]
        await call(client, "delete_event", **where, event_id=message["event_id"])
        assert await call(client, "delete_channel", name="builds") is True
        assert len(await call(client, "list_tasks", board="builds")) == 1
        assert await call(client, "delete_board", board="builds") is True
        assert await amenities(client) == []


async def test_a_subscription_hears_only_its_own_amenity(store):
    async with connect(store) as client:
        filters = {
            "messages": {"agent": "listener", "channels": ["builds"]},
            "tasks": {"agent": "listener", "boards": ["builds"]},
        }
        cursors = {
            name: (await poll_events_mcp(client, name, arguments)).cursor
            for name, arguments in filters.items()
        }
        await use_everywhere(client)
        heard = {}
        for name, arguments in filters.items():
            batch = await poll_events_mcp(client, name, arguments, cursor=cursors[name])
            heard[name] = [event.data["type"] for event in batch.events]
        assert heard == {"messages": ["message.published"], "tasks": ["task.available"]}


async def test_a_clock_with_a_shared_name_fires_as_itself(store):
    saved = store()
    async with connect(store) as client:
        await use_everywhere(client)
        saved.tick(datetime.now(UTC) + timedelta(hours=2))
        [fired] = (await call(client, "list_events", amenity="clocks", name="builds"))[
            "events"
        ]
        assert fired["data"]["name"] == "builds"
        assert fired["data"]["payload"]["clock"] == "builds"


async def test_a_source_can_share_its_name_too(store):
    async with connect(store, off=()) as client:
        await call(client, "create_pypi_monitor", name="builds", package="httpx")
        await use_everywhere(client)
        everywhere = ["clocks", "messages", "tasks", "web-monitors"]
        assert await amenities(client) == everywhere
        with pytest.raises(ToolError, match="already exists"):
            await call(client, "create_npm_monitor", name="builds", package="react")


async def test_python_can_declare_a_clock_and_a_channel_with_one_name(store):
    for _ in range(2):
        clock = Clock("builds", "every 1h")
        channel = Channel("builds")
        async with connect(store, items=[clock, channel]) as client:
            assert (await clock.get()).type == "clock"
            assert (await channel.get()).type == "channel"
            await channel.publish("Red")
            with pytest.raises(ValueError, match="Post to a channel"):
                await clock.publish("Lost")
            assert await amenities(client) == ["clocks", "messages"]


async def test_databases_from_before_shared_names_are_converted(store):
    # Combined feeds are gone, and this database has one with an event it copied.
    old = Definition.create("all", now=datetime.now(UTC)).model_copy(
        update={"type": "aggregate", "config": {"sources": ["builds"]}}
    )
    async with connect(store) as client:
        await call(client, "post", channel="builds", message="Red", from_="ci")
        await call(client, "create_task", board="tests", title="Fix", from_="ci")
        await call(client, "create_clock", name="standup", when="in 1h")
    store().create(old)
    copied = {
        "event_id": "copy",
        "timestamp": datetime.now(UTC).isoformat(),
        "data": {
            "feed": "all",
            "source": "builds",
            "type": "message.published",
            "payload": {"message": "Red"},
        },
    }
    with store()._transaction(write=True) as db:
        db.execute(
            "INSERT INTO entries(feed,event_id,body,forwarded) VALUES('all','copy',?,0)",
            (json.dumps(copied),),
        )
    with store()._transaction(write=True) as db:
        db.execute("DROP INDEX feed_names")
        for column in ("title", "grouping"):
            db.execute(f"ALTER TABLE feeds DROP COLUMN {column}")
        (body,) = db.execute("SELECT body FROM feeds WHERE name='standup'").fetchone()
        db.execute(
            "INSERT INTO feeds(name,id,body,state) VALUES('broken','x',?,'active')",
            (json.dumps(json.loads(body) | {"config": 1}),),
        )
    async with connect(store, off=()) as client:
        assert await amenities(client) == ["messages"]
        assert await amenities(client, "tests") == ["tasks"]
        assert await amenities(client, "standup") == ["clocks"]
        await call(client, "create_task", board="builds", title="New", from_="ci")
        await call(client, "create_task", board="tests", title="Next", from_="ci")
        await call(client, "post", channel="tests", message="Hi", from_="ci")
        await call(client, "post", channel="builds", message="Green", from_="ci")
        assert len(await call(client, "list_tasks", board="tests")) == 2
        [copy] = (
            await call(client, "list_events", amenity="web-monitors", name="all")
        )["events"]
        assert copy["data"]["payload"] == {"message": "Red"}
        left = await call(client, "get_monitor", name="all")
        assert left["status"] == "unavailable"
        assert "no longer combines" in left["error"]
        assert await call(client, "delete_monitor", name="all") is True
        assert await amenities(client, "all") == []
        assert await amenities(client) == ["messages", "tasks"]
