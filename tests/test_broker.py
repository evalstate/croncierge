"""Exercise message delivery, aggregation and history over MCP."""

import asyncio
import json
from contextlib import aclosing
from datetime import datetime

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import EventsClientExtension, poll_events_mcp, subscribe_events

from croncierge import FEED_EVENT, create_server

MESSAGE_EVENT = "message.published"


@pytest.fixture
def server(tmp_path):
    return create_server(tmp_path / "broker.db", catalog=False)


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
        filters = {"feeds": ["releases"], "types": [MESSAGE_EVENT]}
        other_filter = {"feeds": ["Releases"]}
        other_cursor = (await poll_events_mcp(client, FEED_EVENT, other_filter)).cursor
        subscription = subscribe_events(client, FEED_EVENT, filters, delivery="push")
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
        assert event.name == FEED_EVENT
        assert (
            event.data
            == receipt["data"]
            == {
                "feed": "releases",
                "type": MESSAGE_EVENT,
                "payload": payload | {"thread": event.event_id},
            }
        )
        polled = await poll_events_mcp(client, FEED_EVENT, filters, cursor=cursor)
        assert polled.events == [event]
        case_events = await poll_events_mcp(
            client, FEED_EVENT, other_filter, cursor=other_cursor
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
    filters = {"all": True}
    cursor = (await poll_events_mcp(client, FEED_EVENT, filters)).cursor
    with pytest.raises(ToolError):
        await call(
            client,
            "post",
            **({"from": "ci", "channel": "releases", "message": "Ready"} | changes),
        )
    assert not (
        await poll_events_mcp(client, FEED_EVENT, filters, cursor=cursor)
    ).events


@pytest.mark.parametrize("destination", ["alarm", "combined", "paused"])
async def test_only_active_channels_accept_publication(client, destination):
    await call(client, "create_channel", name="paused")
    await call(client, "update_feed", name="paused", paused=True)
    await call(client, "create_clock", name="alarm", when="in 1h")
    await call(
        client,
        "create_aggregate",
        name="combined",
        sources=["paused"],
    )
    with pytest.raises(ToolError):
        await call(
            client, "post", **{"from": "ci"}, channel=destination, message="Ready"
        )
    assert (await call(client, "list_events", feed=destination))["events"] == []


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
    first_page = await call(client, "list_events", feed=channel, limit=1)
    assert first_page["events"] == [first]
    cursor = first_page["next_cursor"]
    assert cursor
    with pytest.raises(ToolError):
        await call(client, "list_events", feed="other", after=cursor)
    next_page = await call(client, "list_events", feed=channel, limit=1, after=cursor)
    assert next_page == {"events": [second], "next_cursor": None}


async def test_aggregate_inbox_keeps_forwarded_event_after_source_deletion(client):
    await call(client, "create_channel", name="source")
    await call(
        client, "post", **{"from": "ci"}, channel="source", message="Before aggregation"
    )
    inbox = await call(
        client,
        "create_aggregate",
        name="inbox",
        inbox=True,
        sources=["source"],
    )
    assert inbox["inbox"] is True
    assert inbox["publishable"] is False
    assert set(inbox["events"]) == {MESSAGE_EVENT}
    assert (await call(client, "list_events", feed="inbox"))["events"] == []
    start = await poll_events_mcp(client, FEED_EVENT, {"feeds": ["inbox"]})
    original = await call(
        client, "post", **{"from": "ci"}, channel="source", message="Keep this"
    )
    native = await poll_events_mcp(
        client, FEED_EVENT, {"feeds": ["inbox"]}, cursor=start.cursor
    )
    assert (await client.call_tool("delete_feed", {"name": "source"})).data is True
    [copy] = (await call(client, "list_events", feed="inbox"))["events"]
    assert copy["event_id"] != original["event_id"]
    assert copy["data"] == {**original["data"], "feed": "inbox", "source": "source"}
    [received] = native.events
    assert received.event_id == copy["event_id"]
    assert received.data == copy["data"]
    for expected in (True, False):
        deletion = await client.call_tool(
            "delete_event", {"feed": "inbox", "event_id": copy["event_id"]}
        )
        assert deletion.data is expected
    assert (await call(client, "list_events", feed="inbox"))["events"] == []


async def test_delete_event_removes_a_message_from_a_channel(client):
    await call(client, "create_channel", name="regular")
    event = await call(
        client, "post", **{"from": "ci"}, channel="regular", message="Take this back"
    )
    for expected in (True, False):
        deletion = await client.call_tool(
            "delete_event", {"feed": "regular", "event_id": event["event_id"]}
        )
        assert deletion.data is expected
    assert (await call(client, "list_events", feed="regular"))["events"] == []


async def test_delete_event_rejects_an_aggregate(client):
    await call(client, "create_channel", name="regular")
    await call(client, "create_aggregate", name="all", sources=["regular"])
    await call(client, "post", **{"from": "ci"}, channel="regular", message="Keep this")
    [copy] = (await call(client, "list_events", feed="all"))["events"]
    with pytest.raises(ToolError):
        await call(client, "delete_event", feed="all", event_id=copy["event_id"])
    assert (await call(client, "list_events", feed="all"))["events"] == [copy]


async def test_rejects_aggregate_dependencies_that_are_missing_or_cyclic(client):
    with pytest.raises(ToolError):
        await call(
            client,
            "create_aggregate",
            name="a",
            sources=["missing"],
        )
    await call(client, "create_channel", name="a")
    await call(client, "create_aggregate", name="b", sources=["a"])
    await call(client, "create_aggregate", name="c", sources=["b"])
    with pytest.raises(ToolError):
        await call(client, "update_feed", name="b", config={"sources": ["c"]})
    assert (await call(client, "get_feed", name="b"))["config"] == {"sources": ["a"]}


async def test_agents_sharing_a_channel_address_each_other_and_reply(client):
    """Each agent filters by its own name, so one channel carries both directions."""
    await call(client, "create_channel", name="builds")
    await call(client, "create_clock", name="bell", when="in 1s")

    async def received(name, cursor=None):
        return await poll_events_mcp(
            client,
            FEED_EVENT,
            {"feeds": ["builds", "bell"], "agent": name},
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
    async with asyncio.timeout(10):
        while not (await call(client, "list_events", feed="bell"))["events"]:
            await asyncio.sleep(0.05)
    for name, direct in {"fixer": request, "caller": reply}.items():
        events = (await received(name, cursors[name])).events
        assert [e.event_id for e in events if e.data["feed"] == "builds"] == [
            news["event_id"],
            direct["event_id"],
        ]
        assert [e.data["type"] for e in events if e.data["feed"] == "bell"] == [
            "clock.fired"
        ]


@pytest.mark.parametrize(
    ("filters", "expected"),
    [
        ({"agent": "fixer"}, ["builds:direct", "deploys:group"]),
        (
            {"feeds": ["builds"], "agent": "fixer"},
            ["builds:direct", "builds:everyone", "deploys:group"],
        ),
        (
            {"types": ["clock.fired"], "agent": "fixer"},
            ["builds:direct", "deploys:group"],
        ),
        (
            {"feeds": ["digest"], "agent": "fixer"},
            [
                "builds:direct",
                "deploys:group",
                "digest:direct",
                "digest:everyone",
            ],
        ),
        (
            {"all": True, "agent": "fixer"},
            [
                "builds:direct",
                "builds:everyone",
                "deploys:group",
                "digest:direct",
                "digest:everyone",
            ],
        ),
    ],
    ids=["alone", "feeds", "unmatched-types", "aggregate", "all"],
)
async def test_agent_filter_selects_messages_by_recipient(client, filters, expected):
    """An aggregate copies builds. Its copies count only when it is selected."""
    await call(client, "create_channel", name="builds")
    await call(client, "create_channel", name="deploys")
    await call(client, "create_aggregate", name="digest", sources=["builds"])
    cursor = (await poll_events_mcp(client, FEED_EVENT, filters)).cursor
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
    page = await poll_events_mcp(client, FEED_EVENT, filters, cursor=cursor)
    assert (
        sorted(f"{e.data['feed']}:{e.data['payload']['message']}" for e in page.events)
        == expected
    )
