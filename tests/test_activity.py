"""The app that shows every event and connection."""

import asyncio
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import EventsClientExtension, poll_events_mcp, subscribe_events
from mcp.shared.exceptions import MCPError
from mcp_types import Implementation
from support import build_server

from croncierge import Amenity, Croncierge
from croncierge.activity import _kind
from croncierge.definitions import Definition


def connect(server, name):
    return Client(
        server,
        extensions=[EventsClientExtension()],
        client_info=Implementation(name=name, version="1.0"),
    )


@pytest.fixture
async def server(tmp_path):
    return build_server(
        tmp_path / "activity.db", off=["web-monitors"], scheduler="local"
    )


async def show(client, **arguments):
    return (await client.call_tool("show_activity", arguments)).structured_content


async def post(client, message, **more):
    arguments = {"channel": "builds", "from": "ci", "message": message, **more}
    result = await client.call_tool("post", arguments)
    return result.structured_content["event_id"]


async def until(client, found):
    async with asyncio.timeout(10):
        while not (result := found(await show(client))):
            await asyncio.sleep(0.02)
        return result


@asynccontextmanager
async def listening(client, arguments):
    async def listen():
        async for _ in subscribe_events(client, "messages", arguments):
            pass

    task = asyncio.create_task(listen())
    try:
        yield
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


async def test_it_shows_who_is_subscribed_and_what_they_got(server):
    async with connect(server, "viewer") as viewer, connect(server, "codex") as codex:
        async with listening(codex, {"agent": "fixer"}):
            [stream] = await until(viewer, lambda shown: shown["subscriptions"])
            assert (stream["agent"], stream["client"]) == ("fixer", "codex 1.0")
            assert (stream["delivery"], stream["sent"]) == ("stream", 0)

            sent = await post(viewer, "main is red", to=["fixer"])
            await post(viewer, "for someone else", to=["writer"])
            [receipt] = await until(
                viewer, lambda shown: shown["events"][-1]["receipts"]
            )
            assert receipt["agent"] == "fixer"
            shown = await show(viewer)
            assert [event["agent"] for event in shown["events"]] == ["ci", "ci"]
            assert [len(event["receipts"]) for event in shown["events"]] == [0, 1]
            assert shown["events"][1]["event_id"] == sent
            assert shown["subscriptions"][0]["sent"] == 1
            result = await viewer.call_tool("show_activity", {})
            assert "main is red [sent to fixer]" in result.content[0].text
        assert await until(viewer, lambda shown: not shown["subscriptions"])
        # Opening the app is left out, since it calls its tool again and again.
        [client] = (await show(codex))["clients"]
        assert (client["client"], client["last_tool"]) == ("viewer 1.0", "post")


async def test_a_poll_counts_as_a_connection(server):
    async with connect(server, "codex") as client:
        everything = {"agent": "fixer", "all": True}
        cursor = (await poll_events_mcp(client, "messages", everything)).cursor
        await post(client, "main is red")
        await poll_events_mcp(client, "messages", everything, cursor=cursor)
        with pytest.raises(MCPError):
            await poll_events_mcp(client, "messages", {"nope": 1})
        shown = await show(client)
        [poll] = shown["subscriptions"]
        assert (poll["delivery"], poll["agent"], poll["sent"]) == ("poll", "fixer", 1)
        assert poll["arguments"] == everything
        [receipt] = shown["events"][0]["receipts"]
        assert receipt["client"] == "codex 1.0"


async def test_it_pages_through_every_feed(server):
    async with connect(server, "viewer") as client:
        for step in range(5):
            await post(client, f"step {step}", channel=f"feed-{step % 2}")

        def summaries(shown):
            return [event["summary"] for event in shown["events"]]

        latest = await show(client, limit=2)
        assert summaries(latest) == ["step 4", "step 3"]
        older = await show(client, limit=3, before=latest["older"])
        assert summaries(older) == ["step 2", "step 1", "step 0"]
        assert older["older"] is None
        newest = latest["events"][0]["position"]
        assert summaries(await show(client, after=newest)) == []
        assert summaries(await show(client, name="feed-1")) == ["step 3", "step 1"]
        assert [feed["name"] for feed in latest["names"]] == ["feed-0", "feed-1"]


async def test_each_feed_names_the_amenity_it_belongs_to(tmp_path):
    server = Croncierge(tmp_path / "groups.db", scheduler="local")
    server.add_amenity(Amenity("reservations"))
    async with connect(server, "viewer") as client:
        await post(client, "hello")
        for name, arguments in {
            "create_clock": {"name": "standup", "when": "every 1h"},
            "create_task": {"board": "tests", "title": "Time it", "from": "ci"},
            "create_pypi_monitor": {"name": "releases", "package": "httpx"},
        }.items():
            await client.call_tool(name, arguments)
        feeds = (await show(client))["names"]
        assert {f["kind"] for f in feeds} == {"channel", "clock", "tasks", "pypi"}
        groups = {f["name"]: f["group"] for f in feeds}
        assert groups == {
            "builds": "messages",
            "releases": "web-monitors",
            "standup": "clocks",
            "tests": "tasks",
        }

        async def feeds(**arguments):
            shown = await show(client, **arguments)
            return {event["name"] for event in shown["events"]}

        assert await feeds(amenity="messages") == {"builds"}
        assert await feeds(amenity="tasks") == {"tests"}
        assert await feeds(amenity="tasks", name="builds") == set()
        assert await feeds(amenity="reservations") == set()


async def test_feeds_that_share_a_name_stay_apart(server):
    async with connect(server, "viewer") as client:
        await post(client, "main is red")
        task = {"board": "builds", "title": "Fix main", "from": "ci"}
        await client.call_tool("create_task", task)

        async def seen(**arguments):
            events = (await show(client, name="builds", **arguments))["events"]
            return [(event["group"], event["summary"]) for event in events]

        message, work = ("messages", "main is red"), ("tasks", "Fix main: created")
        assert await seen() == [work, message]
        assert await seen(amenity="messages") == [message]
        assert await seen(amenity="tasks") == [work]
        feeds = (await show(client))["names"]
        assert {(feed["group"], feed["name"]) for feed in feeds} == {
            ("messages", "builds"),
            ("tasks", "builds"),
        }


async def test_long_text_is_cut_until_you_open_the_event(server):
    async with connect(server, "viewer") as client:
        text = "word " * 500
        event_id = await post(client, text)
        [event] = (await show(client))["events"]
        assert event["shortened"] and len(event["payload"]["message"]) < 400
        [event] = (await show(client, event_id=event_id))["events"]
        assert event["payload"]["message"] == text and not event["shortened"]
        with pytest.raises(ToolError, match="Event not found"):
            await show(client, event_id="0" * 32)


async def test_watching_marks_nothing_as_read(server):
    async with connect(server, "viewer") as client:
        await post(client, "main is red", to=["fixer"])
        await show(client)
        board = await client.call_tool("read_board", {"unread_by": "fixer"})
        assert len(board.structured_content["threads"]) == 1


@pytest.mark.parametrize(
    ("type", "config", "kind"),
    [
        ("catalog", {"source": "fastmcp"}, "pypi"),
        ("catalog", {"source": "npm/react"}, "npm"),
        ("catalog", {"source": "status/github"}, "incidents"),
        ("pypi", {"package": "httpx"}, "pypi"),
    ],
)
def test_the_label_names_what_a_feed_follows(type, config, kind):
    feed = Definition.create("feed", type=type, config=config, now=datetime.now(UTC))
    assert _kind(feed) == kind
