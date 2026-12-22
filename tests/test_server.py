from datetime import timedelta

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import (
    EventsClientExtension,
    list_events,
    new_webhook_secret,
    poll_events_mcp,
)
from mcp.shared.exceptions import MCPError

from croncierge import EVENT, AllowedWebhooks, create_server


async def test_contract(tmp_path):
    server = create_server(tmp_path / "cron.db")
    async with Client(server, extensions=[EventsClientExtension()]) as c:
        tools = {t.name for t in await c.list_tools()}
        assert tools == {
            "create_schedule",
            "list_schedules",
            "preview_schedule",
            "update_schedule",
            "cancel_schedule",
        }
        [event] = await list_events(c)
        assert event.name == EVENT
        assert set(event.delivery) == {"poll", "push"}
        assert set(event.input_schema["properties"]) == {"topic", "schedule_id"}
        assert (await c.call_tool("preview_schedule", {"when": "every 5m"})).data
        assert not (await c.call_tool("list_schedules", {})).data
        response = await c.call_tool(
            "create_schedule", {"name": "coffee", "when": "every 5m", "topic": "work"}
        )
        item = response.structured_content
        assert len(item["upcoming"]) == 3
        arg = {"schedule_id": item["schedule"]["id"]}
        assert (
            await c.call_tool("update_schedule", {**arg, "paused": True})
        ).structured_content["upcoming"] == []
        assert not (await c.call_tool("list_schedules", {"include_paused": False})).data
        assert (
            await c.call_tool("update_schedule", {**arg, "paused": False})
        ).structured_content["upcoming"]
        assert (await c.call_tool("list_schedules", {"topic": "work"})).data
        assert (await c.call_tool("cancel_schedule", arg)).data
        assert not (await c.call_tool("cancel_schedule", arg)).data
        with pytest.raises(ToolError):
            await c.call_tool(
                "create_schedule",
                {"name": "x", "when": "in 10m", "url": "https://example.org"},
            )
        with pytest.raises(ToolError):
            await c.call_tool("create_schedule", {"name": "x", "when": "0 10 * * *"})


def test_only_approved_webhook_origins(tmp_path):
    hooks = AllowedWebhooks(["https://example.org"])
    assert hooks.max_ttl == timedelta(days=1)
    secret = new_webhook_secret()
    hooks._check_target("https://example.org/hooks?id=1", secret)
    for url in (
        "https://other.example.org/hooks",
        "https://example.org:8443/h",
        "https://other.com@example.org/x",
        "http://example.org/",
    ):
        with pytest.raises(MCPError):
            hooks._check_target(url, secret)
    with pytest.raises(ValueError):
        create_server(tmp_path / "cron.db", webhooks=hooks)


async def test_transport_filters_and_live_start(tmp_path):
    import asyncio
    from contextlib import aclosing

    from fastmcp_events import subscribe_events

    server = create_server(tmp_path / "cron.db")
    async with (
        Client(server, extensions=[EventsClientExtension()]) as c,
        asyncio.timeout(10),
    ):
        cursor = (await poll_events_mcp(c, EVENT)).cursor
        for topic in ("red", "green"):
            result = await c.call_tool(
                "create_schedule", {"name": "signal", "when": "in 1s", "topic": topic}
            )
        key = result.structured_content["schedule"]["id"]
        stream = subscribe_events(
            c, EVENT, {"topic": "green"}, delivery="push", cursor=cursor
        )
        async with aclosing(aiter(stream)) as events:
            received = await anext(events)
        assert received.data["schedule_id"] == key
        assert received.data["topic"] == "green"
        assert not (await poll_events_mcp(c, EVENT)).events
        all_events = (await poll_events_mcp(c, EVENT, cursor=cursor)).events
        assert [e.data["topic"] for e in all_events] == ["red", "green"]
        one = (
            await poll_events_mcp(c, EVENT, {"schedule_id": key}, cursor=cursor)
        ).events
        assert [e.event_id for e in one] == [received.event_id]
        assert not (
            await poll_events_mcp(c, EVENT, {"topic": "blue"}, cursor=cursor)
        ).events


async def test_successful_creation_matches_saved_schedule_at_calendar_limit(tmp_path):
    async with Client(create_server(tmp_path / "calendar.db")) as client:
        result = await client.call_tool(
            "create_schedule",
            {"name": "Archive", "when": "every 366d", "start": "9998-12-31T12:00Z"},
        )
        receipt = result.structured_content
        assert receipt["upcoming"] == ["9998-12-31T12:00:00Z"]
        listing = await client.call_tool("list_schedules", {})
        assert listing.structured_content["result"] == [receipt["schedule"]]
