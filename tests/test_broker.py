"""Exercise message delivery, aggregation and history over MCP."""

import asyncio
import json
from contextlib import aclosing
from datetime import datetime

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import EventsClientExtension, poll_events_mcp, subscribe_events
from support import build_server

MESSAGE_EVENT = "message.published"


@pytest.fixture
def server(tmp_path):
    return build_server(tmp_path / "broker.db", off=["web-monitors"])


@pytest.fixture
async def client(server):
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        yield client


async def call(client, tool, **arguments):
    return (await client.call_tool(tool, arguments)).structured_content


async def test_published_envelope_matches_push_and_exact_case_poll(server, client):
    async with Client(server) as publisher, asyncio.timeout(10):
        await call(publisher, "create_channel", name="releases")
        await call(publisher, "create_channel", name="Releases")
        filters = {
            "agent": "listener",
            "channels": ["releases"],
            "types": [MESSAGE_EVENT],
        }
        other_filter = {"agent": "listener", "channels": ["Releases"]}
        other_cursor = (await poll_events_mcp(client, "messages", other_filter)).cursor
        subscription = subscribe_events(client, "messages", filters, delivery="push")
        async with (
            aclosing(aiter(subscription)) as stream,
            asyncio.TaskGroup() as tasks,
        ):
            incoming = tasks.create_task(anext(stream))
            while subscription.cursor is None:
                assert not incoming.done()
                await asyncio.sleep(0.01)
            cursor = subscription.cursor
            other = await call(
                publisher,
                "post",
                **{"from": "ci"},
                channel="Releases",
                message="Ignored",
            )
            payload = {
                "from": "ci",
                "message": "  A release is ready.\n",
                "context": {"package": "fastmcp", "versions": [4, None, True]},
            }
            receipt = await call(publisher, "post", channel="releases", **payload)
            event = await incoming
        assert set(receipt) == {"event_id", "timestamp", "data"}
        assert receipt["event_id"] == event.event_id
        assert datetime.fromisoformat(receipt["timestamp"]) == datetime.fromisoformat(
            event.timestamp
        )
        assert event.name == "messages"
        assert (
            event.data
            == receipt["data"]
            == {
                "name": "releases",
                "type": MESSAGE_EVENT,
                "payload": payload | {"thread": event.event_id},
            }
        )
        polled = await poll_events_mcp(client, "messages", filters, cursor=cursor)
        assert polled.events == [event]
        case_events = await poll_events_mcp(
            client, "messages", other_filter, cursor=other_cursor
        )
        assert [item.event_id for item in case_events.events] == [other["event_id"]]


@pytest.mark.parametrize(
    "changes",
    [
        {"channel": ""},
        {"channel": "/releases"},
        {"channel": "r" * 97},
        {"message": ""},
        {"message": " \t\u2003\n"},
        {"message": "x" * 16385},
        {"context": ["not", "an", "object"]},
        {"context": {"blob": "é" * 8192}},
        {"from": "Claude Code"},
        {"from": None},
        {"to": "reviewer"},
        {"to": [""]},
        {"callback_url": "https://example.invalid"},
    ],
)
async def test_publish_rejects_invalid_arguments_without_emitting(client, changes):
    await call(client, "create_channel", name="releases")
    filters = {"agent": "listener", "all": True}
    cursor = (await poll_events_mcp(client, "messages", filters)).cursor
    with pytest.raises(ToolError):
        await call(
            client,
            "post",
            **({"from": "ci", "channel": "releases", "message": "Ready"} | changes),
        )
    assert not (
        await poll_events_mcp(client, "messages", filters, cursor=cursor)
    ).events


async def test_a_paused_channel_accepts_no_messages(client):
    await call(client, "create_channel", name="paused")
    await call(client, "update_channel", name="paused", paused=True)
    with pytest.raises(ToolError):
        await call(client, "post", **{"from": "ci"}, channel="paused", message="Ready")
    assert (await call(client, "list_events", amenity="messages", name="paused"))[
        "events"
    ] == []


async def test_history_pages_independent_repeats_with_bounded_unicode_payload(client):
    channel = "r" * 96
    await call(client, "create_channel", name=channel)
    await call(client, "create_channel", name="other")
    context = {"text": "é" * 8186}
    assert len(json.dumps(context, ensure_ascii=False).encode()) == 16384
    args = {
        "from": "ci",
        "channel": channel,
        "message": "é" * 4096,
        "context": context,
    }
    first = await call(client, "post", **args)
    second = await call(client, "post", **args)
    assert first["event_id"] != second["event_id"]
    first_page = await call(
        client, "list_events", amenity="messages", name=channel, limit=1
    )
    assert first_page["events"] == [first]
    cursor = first_page["next_cursor"]
    assert cursor
    with pytest.raises(ToolError):
        await call(
            client, "list_events", amenity="messages", name="other", after=cursor
        )
    next_page = await call(
        client, "list_events", amenity="messages", name=channel, limit=1, after=cursor
    )
    assert next_page == {"events": [second], "next_cursor": None}


async def test_delete_event_removes_a_message_from_a_channel(client):
    await call(client, "create_channel", name="regular")
    event = await call(
        client, "post", **{"from": "ci"}, channel="regular", message="Take this back"
    )
    for expected in (True, False):
        deletion = await client.call_tool(
            "delete_event",
            {"amenity": "messages", "name": "regular", "event_id": event["event_id"]},
        )
        assert deletion.data is expected
    assert (await call(client, "list_events", amenity="messages", name="regular"))[
        "events"
    ] == []


async def test_agents_sharing_a_channel_address_each_other_and_reply(client):
    """Each agent filters by its own name, so one channel carries both directions."""
    await call(client, "create_channel", name="builds")

    async def received(name, cursor=None):
        return await poll_events_mcp(
            client,
            "messages",
            {"channels": ["builds"], "agent": name},
            cursor=cursor,
        )

    cursors = {name: (await received(name)).cursor for name in ("fixer", "caller")}
    news = await call(
        client, "post", channel="builds", message="Main is red", **{"from": "ci"}
    )
    request = await call(
        client,
        "post",
        channel="builds",
        message="Fix main",
        **{"from": "caller"},
        to=["fixer"],
    )
    reply = await call(
        client,
        "reply",
        message_id=request["event_id"],
        message="Fixed",
        **{"from": "fixer"},
    )
    assert "to" not in news["data"]["payload"]
    assert reply["data"]["payload"] == {
        "from": "fixer",
        "to": ["caller"],
        "in_reply_to": request["event_id"],
        "thread": request["event_id"],
        "message": "Fixed",
        "context": {},
    }
    for name, direct in {"fixer": request, "caller": reply}.items():
        events = (await received(name, cursors[name])).events
        assert [e.event_id for e in events] == [news["event_id"], direct["event_id"]]


@pytest.mark.parametrize(
    ("filters", "expected"),
    [
        ({"agent": "fixer"}, ["builds:direct", "deploys:group"]),
        (
            {"channels": ["builds"], "agent": "fixer"},
            ["builds:direct", "builds:everyone", "deploys:group"],
        ),
        (
            {"all": True, "agent": "fixer"},
            [
                "builds:direct",
                "builds:everyone",
                "builds:nobody",
                "builds:other",
                "deploys:group",
            ],
        ),
    ],
    ids=["alone", "channels", "all"],
)
async def test_agent_filter_selects_messages_by_recipient(client, filters, expected):
    await call(client, "create_channel", name="builds")
    await call(client, "create_channel", name="deploys")
    cursor = (await poll_events_mcp(client, "messages", filters)).cursor
    for feed, message, sender, recipients in (
        ("builds", "direct", "ci", {"to": ["fixer"]}),
        ("builds", "everyone", "ci", {}),
        ("builds", "other", "ci", {"to": ["reviewer"]}),
        ("builds", "nobody", "ci", {"to": []}),
        ("builds", "own", "fixer", {}),
        ("builds", "note-to-self", "fixer", {"to": ["fixer"]}),
        ("deploys", "group", "ci", {"to": ["reviewer", "fixer"]}),
    ):
        receipt = await call(
            client,
            "post",
            channel=feed,
            message=message,
            **{"from": sender},
            **recipients,
        )
        payload = receipt["data"]["payload"]
        assert payload.get("to") == recipients.get("to")
    page = await poll_events_mcp(client, "messages", filters, cursor=cursor)
    assert (
        sorted(f"{e.data['name']}:{e.data['payload']['message']}" for e in page.events)
        == expected
    )
