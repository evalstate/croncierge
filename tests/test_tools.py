"""Exercise each public feed tool through MCP."""

import re
from datetime import UTC, datetime, timedelta

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import EventsClientExtension, list_events
from support import EVENT_NAMES

from croncierge import FEED_EVENT, create_server
from croncierge._ai import installed


@pytest.fixture
async def client(tmp_path):
    async with Client(
        create_server(tmp_path / "broker.db"), extensions=[EventsClientExtension()]
    ) as client:
        yield client


async def call(client, tool, /, **arguments):
    return (await client.call_tool(tool, arguments)).structured_content


async def clock(client, name="release-review", **config):
    return await call(
        client, "create_clock", name=name, **{"when": "every 15m", **config}
    )


async def listing(client, **filters):
    return (await call(client, "list_feeds", **filters))["result"]


async def test_standalone_tool_surface(client):
    tools = {tool.name: tool for tool in await client.list_tools()}
    # Dagster AI needs Python below 3.14.
    monitors = (
        {"create_agent_monitor", "create_decision_monitor"} if installed() else set()
    )
    assert set(tools) == monitors | {
        "list_feeds",
        "get_feed",
        "create_clock",
        "create_channel",
        "create_aggregate",
        "create_pypi_feed",
        "create_npm_feed",
        "create_github_feed",
        "create_incident_feed",
        "create_earthquake_feed",
        "create_weather_feed",
        "update_feed",
        "delete_feed",
        "post",
        "reply",
        "read_board",
        "read_channel",
        "read_thread",
        "show_board",
        "edit_message",
        "label_message",
        "mark_read",
        "create_task",
        "claim_task",
        "update_task",
        "finish_task",
        "list_tasks",
        "show_tasks",
        "show_activity",
        "list_events",
        "delete_event",
    }
    for name in (
        "list_feeds",
        "get_feed",
        "list_events",
    ):
        assert tools[name].annotations.read_only_hint
    for name in ("delete_feed", "delete_event"):
        assert tools[name].annotations.destructive_hint
        assert tools[name].annotations.idempotent_hint
    for name, fields in {
        "create_clock": {
            "name",
            "when",
            "timezone",
            "start",
            "stop_at",
            "note",
            "context",
            "inbox",
            "retention",
            "preview",
        },
        "create_channel": {"name", "inbox", "retention", "preview"},
        "create_aggregate": {"name", "sources", "inbox", "retention", "preview"},
        "create_pypi_feed": {
            "name",
            "package",
            "every",
            "inbox",
            "retention",
            "preview",
            "stop_n",
            "stop_at",
        },
        "update_feed": {
            "name",
            "config",
            "paused",
            "snooze_until",
            "retention",
            "stop_n",
            "stop_at",
            "type",
        },
        "get_feed": {"name", "type"},
        "delete_feed": {"name", "type"},
        "list_feeds": {"type", "status", "inbox", "limit", "offset"},
        "post": {"channel", "message", "context", "from", "to"},
        "reply": {"message_id", "message", "context", "from", "to"},
        "read_board": {
            "limit",
            "replies",
            "before",
            "since",
            "agent",
            "text",
            "unread_by",
            "label",
        },
        "read_channel": {
            "channel",
            "limit",
            "replies",
            "before",
            "since",
            "agent",
            "text",
            "unread_by",
            "label",
        },
        "read_thread": {"message_id", "limit", "after"},
        "edit_message": {"message_id", "message", "from"},
        "label_message": {"message_id", "add", "remove", "from"},
        "mark_read": {"message_ids", "from"},
        "list_events": {"feed", "limit", "after", "type"},
        "delete_event": {"feed", "event_id", "type"},
    }.items():
        assert set(tools[name].input_schema["properties"]) == fields


async def test_event_discovery_exposes_native_envelope_and_logical_clock_schema(client):
    events = await list_events(client)
    assert FEED_EVENT == "feed.event"
    assert [event.name for event in events] == EVENT_NAMES
    envelope = {event.name: event for event in events}[FEED_EVENT]
    assert set(envelope.delivery) == {"poll", "push"}
    assert set(envelope.payload_schema["required"]) == {"feed", "type", "payload"}
    detail = await clock(client)
    assert detail["subscription"] == {
        "name": FEED_EVENT,
        "arguments": {"feeds": ["release-review"]},
    }
    assert set(detail["events"]) == {"clock.fired"}
    assert set(detail["events"]["clock.fired"]["properties"]) == {
        "clock",
        "scheduled_for",
        "note",
        "context",
    }


async def test_preview_is_read_only_and_matches_anchored_creation(client):
    start = datetime.now(UTC) + timedelta(days=1)
    config = {
        "when": "every 15m",
        "start": start.isoformat(),
        "stop_at": (start + timedelta(minutes=15)).isoformat(),
    }
    args = {"name": "release-review", **config}
    preview = await call(client, "create_clock", **args, preview=True)
    assert preview["preview"] is True
    assert await listing(client) == []
    receipt = await call(client, "create_clock", **args)
    assert receipt["preview"] is False
    assert receipt["upcoming"] == preview["upcoming"]
    assert [datetime.fromisoformat(t) for t in receipt["upcoming"]] == [
        start,
        start + timedelta(minutes=15),
    ]
    saved = await call(client, "get_feed", name="release-review")
    assert saved["config"] == receipt["config"]
    assert saved["upcoming"] == receipt["upcoming"]


async def test_aggregate_preview_checks_dependencies_without_creating_a_feed(client):
    args = {"name": "combined", "sources": ["source"]}
    with pytest.raises(ToolError):
        await call(client, "create_aggregate", **args, preview=True)
    assert await listing(client) == []

    await call(client, "create_channel", name="source")
    preview = await call(client, "create_aggregate", **args, preview=True)
    assert preview["preview"] is True
    assert set(preview["events"]) == {"message.published"}
    assert [feed["name"] for feed in await listing(client)] == ["source"]


@pytest.mark.parametrize("kind", ["clock", "aggregate"])
async def test_preview_rejects_duplicate_feed_name_without_overwriting_it(client, kind):
    await call(client, "create_channel", name="source")
    if kind == "clock":
        await clock(client, "original", when="in 2h")
    else:
        await call(client, "create_aggregate", name="original", sources=["source"])
    with pytest.raises(ToolError):
        await call(
            client,
            "create_clock",
            name="original",
            when="in 1h",
            preview=True,
        )
    [original, _] = await listing(client)
    assert original["name"] == "original"
    assert original["type"] == kind


async def test_one_shot_receipt_has_only_its_deadline(client):
    receipt = await clock(client, when="in 3h")
    assert receipt["status"] == "active"
    assert receipt["upcoming"] == [receipt["next_at"]]
    [summary] = await listing(client)
    assert set(summary) == {
        "name",
        "type",
        "status",
        "inbox",
        "retention",
        "publishable",
        "next_at",
    }
    assert summary == {key: receipt[key] for key in summary}


async def test_name_collision_keeps_existing_definition(client):
    original = await clock(client, when="in 1h")
    with pytest.raises(ToolError, match="already exists"):
        await clock(client, when="in 2h")
    saved = await call(client, "get_feed", name="release-review")
    assert saved["type"] == "clock"
    assert saved["next_at"] == original["next_at"]


async def test_listing_filters_intersect_and_pagination_is_alphabetical(client):
    await clock(client, "zebra", when="in 1h")
    await call(client, "update_feed", name="zebra", paused=True)
    await clock(client, "aardvark", when="in 2h")
    await call(client, "create_channel", name="moose", inbox=True)
    assert [item["name"] for item in await listing(client, limit=2)] == [
        "aardvark",
        "moose",
    ]
    assert [item["name"] for item in await listing(client, limit=2, offset=2)] == [
        "zebra",
    ]
    assert [
        item["name"]
        for item in await listing(client, type="clock", status="active", inbox=False)
    ] == ["aardvark"]
    assert await listing(client, type="clock", status="active", inbox=True) == []


async def test_pause_and_resume_preserve_a_future_deadline(client):
    initial = await clock(client)
    paused = await call(client, "update_feed", name=initial["name"], paused=True)
    assert paused["upcoming"] == []
    assert paused["status"] == "paused"
    assert await listing(client, status="active") == []
    resumed = await call(client, "update_feed", name=initial["name"], paused=False)
    assert resumed["status"] == "active"
    assert resumed["upcoming"] == initial["upcoming"]


async def test_snooze_replaces_just_the_next_deadline(client):
    initial = await clock(client)
    first, second, third = initial["upcoming"]
    deferred = datetime.fromisoformat(first) + timedelta(minutes=1)
    result = await call(
        client, "update_feed", name=initial["name"], snooze_until=deferred.isoformat()
    )
    assert datetime.fromisoformat(result["upcoming"][0]) == deferred
    assert result["upcoming"][1:] == [second, third]


async def test_partial_config_update_replaces_payload_without_changing_timing(client):
    initial = await clock(client, note="Build 61", context={"build": 61})
    updated = await call(
        client, "update_feed", name=initial["name"], config={"note": ""}
    )
    assert updated["config"] == {**initial["config"], "note": ""}
    assert updated["upcoming"] == initial["upcoming"]


async def test_delete_is_idempotent_and_removes_only_one_feed(client):
    await clock(client, "first")
    await clock(client, "other")
    for expected in (True, False):
        result = await client.call_tool("delete_feed", {"name": "first"})
        assert result.data is expected
    assert [item["name"] for item in await listing(client)] == ["other"]
    with pytest.raises(ToolError):
        await call(client, "update_feed", name="first", paused=True)


@pytest.mark.parametrize(
    "changes",
    [
        {},
        {"paused": True, "snooze_until": "in 1h"},
        {"snooze_until": "in 5m"},
        {"config": {"context": {"text": "é" * 8200}}},
        {"config": {"callback_url": "https://example.invalid"}},
        {"retention": "367d"},
    ],
)
async def test_failed_edit_keeps_the_original_definition(client, changes):
    original = await clock(client)
    with pytest.raises(ToolError):
        await call(client, "update_feed", name=original["name"], **changes)
    saved = await call(client, "get_feed", name=original["name"])
    for field in ("status", "config", "upcoming", "retention"):
        assert saved[field] == original[field]


@pytest.mark.parametrize(
    "overrides",
    [
        {"url": "https://example.invalid"},
        {"tool": "post"},
        {"token": "secret"},
        {"owner": "abc"},
        {"type": "clock"},
        {"config": {"note": "Nested settings"}},
        {"name": "with spaces"},
        {"name": ""},
        {"note": "x" * 4097},
        {"when": "0 9 * * 1-5"},
        {"inbox": True, "retention": "1h"},
    ],
)
async def test_invalid_create_cannot_leave_a_feed_behind(client, overrides):
    args = {"name": "alarm", "when": "in 1h"}
    with pytest.raises(ToolError):
        await call(client, "create_clock", **(args | overrides))
    assert await listing(client) == []


@pytest.mark.parametrize("page", [{"limit": 0}, {"limit": 101}, {"offset": -1}])
async def test_reject_invalid_page_bounds(client, page):
    with pytest.raises(ToolError):
        await listing(client, **page)


async def test_receipt_clock_matches_relative_start_end_and_snooze(client):
    initial = await clock(client, when="every 5m", start="in 10m", stop_at="in 20m")
    now = datetime.fromisoformat(initial["now"])
    assert [datetime.fromisoformat(t) for t in initial["upcoming"]] == [
        now + timedelta(minutes=offset) for offset in (10, 15, 20)
    ]
    updated = await call(
        client, "update_feed", name=initial["name"], snooze_until="in 14m"
    )
    assert datetime.fromisoformat(updated["upcoming"][0]) == datetime.fromisoformat(
        updated["now"]
    ) + timedelta(minutes=14)


async def test_core_tools_explain_the_settings_an_agent_must_fill_in(client):
    tools = {tool.name: tool for tool in await client.list_tools()}
    assert "Wake an agent up" in tools["create_clock"].description
    assert "talk to each other" in tools["create_channel"].description
    assert "Start a thread" in tools["post"].description
    assert "in its thread" in tools["reply"].description
    assert tools["read_board"].annotations.model_dump(by_alias=True)["readOnlyHint"]
    for name in ("create_clock", "create_channel", "create_aggregate", "post", "reply"):
        for field, schema in tools[name].input_schema["properties"].items():
            assert schema.get("description"), f"{name}.{field}"


@pytest.mark.parametrize("catalog", [True, False])
async def test_instructions_name_only_tools_the_server_offers(tmp_path, catalog):
    server = create_server(tmp_path / "broker.db", catalog=catalog)
    async with Client(server) as client:
        offered = {tool.name for tool in await client.list_tools()}
    named = set(re.findall(r"create_[a-z]+(?:_feed)?\b", server.instructions or ""))
    assert {"create_clock"} <= named <= offered
    assert ("create_pypi_feed" in named) == catalog


async def test_publishing_to_the_wrong_feed_points_to_a_channel(client):
    await call(client, "create_channel", name="builds")
    await call(client, "create_aggregate", name="all", sources=["builds"])
    with pytest.raises(ToolError, match="Post to a channel"):
        await call(client, "post", **{"from": "ci"}, channel="all", message="Hello")
