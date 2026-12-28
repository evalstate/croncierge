import asyncio
from contextlib import aclosing
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from fastmcp import Client, FastMCP
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from fastmcp_events import (
    EventsClientExtension,
    EventsExtension,
    new_webhook_secret,
    poll_events_mcp,
    subscribe_events,
)
from mcp.shared.exceptions import MCPError
from support import build_server, serve

from croncierge import AllowedWebhooks, create_server
from croncierge.sqlite import SQLiteStore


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
    server = create_server(tmp_path / "cron.db")
    async with (
        Client(server, extensions=[EventsClientExtension()]) as client,
        asyncio.timeout(10),
    ):
        wildcard = {"all": True}
        cursor = (await poll_events_mcp(client, "clocks", wildcard)).cursor
        await client.call_tool("create_clock", {"name": "red", "when": "in 1h"})
        created = await client.call_tool(
            "create_clock",
            {"name": "green", "when": "in 1s"},
        )
        stream = subscribe_events(
            client, "clocks", {"clocks": ["green"]}, delivery="push", cursor=cursor
        )
        async with aclosing(aiter(stream)) as events:
            received = await anext(events)
        assert received.data == {
            "name": "green",
            "type": "clock.fired",
            "payload": {
                "clock": "green",
                "scheduled_for": created.structured_content["next_at"],
                "note": "",
                "context": {},
            },
        }
        assert not (await poll_events_mcp(client, "clocks", wildcard)).events
        all_events = (
            await poll_events_mcp(client, "clocks", wildcard, cursor=cursor)
        ).events
        assert all_events == [received]
        for names in (["red"], ["blue"]):
            page = await poll_events_mcp(
                client, "clocks", {"clocks": names}, cursor=cursor
            )
            assert not page.events


async def test_successful_creation_matches_saved_clock_at_calendar_limit(tmp_path):
    async with Client(create_server(tmp_path / "calendar.db")) as client:
        result = await client.call_tool(
            "create_clock",
            {"name": "archive", "when": "every 366d", "start": "9998-12-31T12:00Z"},
        )
        assert result.structured_content["upcoming"] == ["9998-12-31T12:00:00Z"]
        saved = await client.call_tool("get_clock", {"name": "archive"})
        assert (
            saved.structured_content["upcoming"]
            == result.structured_content["upcoming"]
        )


async def test_clock_events_go_through_fastmcp_and_nothing_keeps_them(
    tmp_path, monkeypatch
):
    emitted = []
    emit = EventsExtension.emit

    async def watched(self, event, **kwargs):
        emitted.append(kwargs["event_id"])
        await emit(self, event, **kwargs)

    monkeypatch.setattr(EventsExtension, "emit", watched)
    server = create_server(tmp_path / "failure.db")
    async with (
        Client(server, extensions=[EventsClientExtension()]) as client,
        asyncio.timeout(10),
    ):
        filters = {"all": True}
        start = await poll_events_mcp(client, "clocks", filters)
        for name in ("first", "second"):
            await client.call_tool(
                "create_clock",
                {"name": name, "when": "in 1s"},
            )
        stream = subscribe_events(
            client, "clocks", filters, delivery="push", cursor=start.cursor
        )
        async with aclosing(aiter(stream)) as events:
            received = [await anext(events), await anext(events)]
        assert [event.data["name"] for event in received] == ["first", "second"]
        assert emitted == [event.event_id for event in received]
        store = SQLiteStore(tmp_path / "failure.db")
        assert not store.waiting()
        assert not store.recent(now=datetime.now(UTC), limit=10)
        for event in received:
            name = event.data["name"]
            saved = await client.call_tool("get_clock", {"name": name})
            assert saved.structured_content["status"] == "completed"
            history = await client.call_tool(
                "list_events", {"amenity": "clocks", "name": name}
            )
            assert [
                item["event_id"] for item in history.structured_content["events"]
            ] == [event.event_id]


async def test_authenticated_worker_composes_on_http_after_caller_disconnects(tmp_path):
    tokens = StaticTokenVerifier(
        tokens={
            "creator-token": {"client_id": "creator", "sub": "owner"},
            "worker-token": {"client_id": "worker", "sub": "owner"},
        }
    )
    broker = build_server(tmp_path / "broker.db", auth=tokens, off=["web-monitors"])
    reports = FastMCP("Reports")

    @reports.tool
    def review(build: int) -> str:
        return f"Reviewed build {build}"

    async with (
        serve(broker.http_app()) as (url, _),
        asyncio.timeout(15),
        Client(reports) as reports_client,
    ):
        endpoint = url + "/mcp"
        async with httpx.AsyncClient(trust_env=False) as http:
            for headers in ({}, {"Authorization": "Bearer wrong"}):
                response = await http.post(endpoint, headers=headers, json={})
                assert response.status_code == 401
        async with Client(
            endpoint, auth="worker-token", extensions=[EventsClientExtension()]
        ) as worker:
            subscription = subscribe_events(
                worker, "clocks", {"clocks": ["review"]}, delivery="push"
            )
            async with (
                aclosing(aiter(subscription)) as stream,
                asyncio.TaskGroup() as tasks,
            ):
                incoming = tasks.create_task(anext(stream))
                while subscription.cursor is None:
                    assert not incoming.done()
                    await asyncio.sleep(0.01)
                async with Client(endpoint, auth="creator-token") as caller:
                    await caller.call_tool(
                        "create_clock",
                        {"name": "review", "when": "in 2s", "context": {"build": 61}},
                    )
                assert not caller.is_connected()
                assert not incoming.done()
                event = await incoming
        result = await reports_client.call_tool(
            "review", event.data["payload"]["context"]
        )
        assert result.data == "Reviewed build 61"
