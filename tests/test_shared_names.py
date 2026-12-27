"""Channels, task boards and clocks can have the same name."""

import json
import os
from datetime import UTC, datetime, timedelta

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import EventsClientExtension, poll_events_mcp
from test_postgres import dsn  # noqa: F401

from croncierge import FEED_EVENT, Clock, Croncierge, Feed, PostgresStore, SQLiteStore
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
    options.setdefault("catalog", False)
    server = Croncierge(store=store(), scheduler="local", **options)
    return Client(server, extensions=[EventsClientExtension()])


async def call(client, tool, **arguments):
    arguments = {name.rstrip("_"): value for name, value in arguments.items()}
    content = (await client.call_tool(tool, arguments)).structured_content
    return content["result"] if content.keys() == {"result"} else content


async def use_everywhere(client, name="builds"):
    await call(client, "post", channel=name, message="Red", from_="ci")
    await call(client, "create_task", board=name, title="Fix it", from_="ci")
    await call(client, "create_clock", name=name, when="in 1h", note="Check")


async def types(client, **filters):
    return [f["type"] for f in await call(client, "list_feeds", **filters)]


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
        assert await types(client) == ["channel", "clock", "tasks"]
        with pytest.raises(ToolError, match="already exists"):
            await call(client, "create_clock", name="builds", when="in 1h")
    # Saved feeds still belong to the same amenities after a restart.
    async with connect(store) as client:
        await call(client, "post", channel="builds", message="Green", from_="ci")
        await call(client, "create_task", board="builds", title="More", from_="ci")
        assert await types(client) == ["channel", "clock", "tasks"]


async def test_tools_ask_for_a_type_when_a_name_is_shared(store):
    async with connect(store) as client:
        await use_everywhere(client)
        for tool in ("get_feed", "update_feed", "delete_feed"):
            with pytest.raises(ToolError, match="channel, clock, tasks"):
                await call(client, tool, name="builds")
        with pytest.raises(ToolError, match="Pass type"):
            await call(client, "list_events", feed="builds")
        with pytest.raises(ToolError, match="No pypi feed"):
            await call(client, "get_feed", name="builds", type="pypi")

        clock = await call(client, "get_feed", name="builds", type="clock")
        assert (clock["config"]["note"], clock["type"]) == ("Check", "clock")
        assert clock["subscription"]["arguments"] == {
            "feeds": ["builds"],
            "types": ["clock.fired"],
        }
        paused = await call(
            client, "update_feed", name="builds", type="clock", paused=True
        )
        assert paused["status"] == "paused"
        await call(client, "post", channel="builds", message="Still open", from_="ci")
        history = {
            kind: await call(client, "list_events", feed="builds", type=kind)
            for kind in ("channel", "tasks", "clock")
        }
        assert {k: len(v["events"]) for k, v in history.items()} == {
            "channel": 2,
            "tasks": 1,
            "clock": 0,
        }


async def test_deleting_one_keeps_the_others(store):
    async with connect(store) as client:
        await use_everywhere(client)
        assert await call(client, "delete_feed", name="builds", type="clock") is True
        assert len((await call(client, "read_board"))["threads"]) == 1
        assert len(await call(client, "list_tasks", board="builds")) == 1
        [message] = (await call(client, "list_events", feed="builds", type="channel"))[
            "events"
        ]
        await call(
            client,
            "delete_event",
            feed="builds",
            type="channel",
            event_id=message["event_id"],
        )
        assert await call(client, "delete_feed", name="builds", type="channel") is True
        assert len(await call(client, "list_tasks", board="builds")) == 1
        # One is left, so its name is enough again.
        assert (await call(client, "get_feed", name="builds"))["type"] == "tasks"
        assert await call(client, "delete_feed", name="builds") is True
        assert await types(client) == []


async def test_types_narrow_a_subscription_to_a_shared_name(store):
    async with connect(store) as client:
        both = {"feeds": ["builds"]}
        only = {"feeds": ["builds"], "types": ["message.published"]}
        cursors = [
            (await poll_events_mcp(client, FEED_EVENT, f)).cursor for f in (both, only)
        ]
        await use_everywhere(client)
        heard = [
            [
                event.data["type"]
                for event in (
                    await poll_events_mcp(client, FEED_EVENT, f, cursor=cursor)
                ).events
            ]
            for f, cursor in zip((both, only), cursors, strict=True)
        ]
        assert heard == [["message.published", "task.available"], ["message.published"]]


async def test_a_clock_with_a_shared_name_fires_as_itself(store):
    saved = store()
    async with connect(store) as client:
        await use_everywhere(client)
        saved.tick(datetime.now(UTC) + timedelta(hours=2))
        [fired] = (await call(client, "list_events", feed="builds", type="clock"))[
            "events"
        ]
        assert fired["data"]["feed"] == "builds"
        assert fired["data"]["payload"]["clock"] == "builds"


async def test_a_source_keeps_its_name_to_itself(store):
    async with connect(store, catalog=True) as client:
        await call(client, "create_channel", name="builds")
        await call(client, "create_pypi_feed", name="all", package="httpx")
        for tool, arguments in {
            "post": {"channel": "all", "message": "Hi", "from_": "ci"},
            "create_channel": {"name": "all"},
            "create_task": {"board": "all", "title": "Fix", "from_": "ci"},
            "create_clock": {"name": "all", "when": "in 1h"},
        }.items():
            with pytest.raises(ToolError, match=r"already|does not accept"):
                await call(client, tool, **arguments)
        with pytest.raises(ToolError, match="already exists"):
            await call(client, "create_npm_feed", name="builds", package="react")


async def test_python_can_declare_a_clock_and_a_channel_with_one_name(store):
    for _ in range(2):
        clock = Clock("builds", "every 1h", publishable=True)
        channel = Feed("builds")
        async with connect(store, feeds=[clock, channel]) as client:
            assert (await clock.get()).type == "clock"
            assert (await channel.get()).type == "channel"
            await channel.publish("Red")
            with pytest.raises(ValueError, match="also named"):
                await clock.publish("Lost")
            assert await types(client) == ["channel", "clock"]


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
    async with connect(store) as client:
        assert await types(client) == ["aggregate", "channel", "clock", "tasks"]
        await call(client, "create_task", board="builds", title="New", from_="ci")
        await call(client, "create_task", board="tests", title="Next", from_="ci")
        await call(client, "post", channel="tests", message="Hi", from_="ci")
        await call(client, "post", channel="builds", message="Green", from_="ci")
        assert len(await call(client, "list_tasks", board="tests")) == 2
        [copy] = (await call(client, "list_events", feed="all"))["events"]
        assert copy["data"]["payload"] == {"message": "Red"}
        left = await call(client, "get_feed", name="all")
        assert left["status"] == "unavailable"
        assert "no longer combines" in left["error"]
        assert await call(client, "delete_feed", name="all") is True
        assert (await types(client)).count("tasks") == 2
