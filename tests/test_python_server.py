"""Exercise the public Python API and its shared MCP state."""

import asyncio
from contextlib import aclosing

from fastmcp import Client, FastMCP
from fastmcp_events import EventsClientExtension, poll_events_mcp, subscribe_events

from croncierge import FEED_EVENT, Croncierge, SQLiteStore


async def test_python_can_manage_an_inbox_before_serving(tmp_path):
    server = Croncierge(store=SQLiteStore(tmp_path / "broker.db"))
    assert isinstance(server, FastMCP)

    topic = await server.create_feed("engineering", retention="1h")
    aggregate = await server.create_feed(
        "on-call", type="aggregate", inbox=True, config={"sources": ["engineering"]}
    )
    published = await server.publish("engineering", "The rollout has completed")
    inbox = await server.list_events("on-call")

    assert topic.retention == "1h"
    assert aggregate.inbox
    [event] = inbox.events
    assert event.data.feed == "on-call"
    assert event.data.source == "engineering"
    assert event.data.type == "message.published"
    assert event.data.payload == {"message": "The rollout has completed", "context": {}}
    assert event.event_id != published.event_id
    assert await server.delete_event("on-call", event.event_id)
    assert not await server.delete_event("on-call", event.event_id)
    assert (await server.list_events("on-call")).events == []
    assert (await server.list_events("engineering")).events == [published]


async def test_direct_publishes_and_mcp_tool_calls_share_one_broker(tmp_path):
    server = Croncierge(store=SQLiteStore(tmp_path / "broker.db"), catalog=False)
    await server.create_feed("engineering", retention="1h")
    async with Client(server) as client:
        response = await client.call_tool("get_feed", {"name": "engineering"})
        assert response.structured_content["retention"] == "1h"
        published = await server.publish("engineering", "From Python")
        history = await client.call_tool("list_events", {"feed": "engineering"})
        assert history.structured_content["events"] == [
            published.model_dump(mode="json")
        ]

        await client.call_tool("create_feed", {"name": "handoff", "inbox": True})
        response = await client.call_tool(
            "publish",
            {"feed": "handoff", "message": "From MCP", "context": {"ticket": 12}},
        )
        handoff = await server.get_feed("handoff")
        assert handoff.inbox
        [event] = (await server.list_events("handoff")).events
        assert event.model_dump(mode="json") == response.structured_content
        assert await server.delete_event("handoff", event.event_id)
        history = await client.call_tool("list_events", {"feed": "handoff"})
        assert history.structured_content["events"] == []


async def test_python_created_clock_fires_as_native_mcp_event(tmp_path):
    server = Croncierge(store=SQLiteStore(tmp_path / "broker.db"), catalog=False)
    filters = {"feeds": ["rollout-review"], "types": ["clock.fired"]}
    async with (
        Client(server, extensions=[EventsClientExtension()]) as client,
        asyncio.timeout(10),
    ):
        initial = await poll_events_mcp(client, FEED_EVENT, filters)
        receipt = await server.create_feed(
            "rollout-review",
            type="clock",
            config={
                "when": "in 1s",
                "note": "Review the rollout",
                "context": {"ticket": 12},
            },
        )
        subscription = subscribe_events(
            client, FEED_EVENT, filters, delivery="push", cursor=initial.cursor
        )
        async with aclosing(aiter(subscription)) as stream:
            event = await anext(stream)

        assert event.name == FEED_EVENT
        assert event.data["feed"] == receipt.name
        assert event.data["type"] == "clock.fired"
        assert event.data["payload"]["note"] == "Review the rollout"
        assert event.data["payload"]["context"] == {"ticket": 12}
        [record] = (await server.list_events(receipt.name)).events
        assert record.event_id == event.event_id
        response = await client.call_tool("get_feed", {"name": receipt.name})
        assert response.structured_content["status"] == "completed"
