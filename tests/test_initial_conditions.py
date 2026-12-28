"""Verify first-condition delivery, replay, and re-arming over MCP."""

import asyncio
from contextlib import AsyncExitStack
from dataclasses import replace

from fastmcp import Client
from fastmcp_events import EventsClientExtension, poll_events_mcp
from support import build_server, next_push, serve

from croncierge import Monitor, site_checks
from croncierge.broker import Broker

ORIGIN = "https://status.example.com"
URL = ORIGIN + "/health"
FILTER = {"monitors": ["ready"]}


async def test_first_json_match_push_history_and_rearm(tmp_path, monkeypatch):
    ready = True

    async def fetch(url, **options):
        assert url == URL
        return site_checks._Page(
            200,
            url,
            "application/json",
            b'{"ready":true}' if ready else b'{"ready":false}',
        )

    monkeypatch.setattr(site_checks, "_fetch", fetch)
    producer = Broker.producer

    def quick_checks(self, definition):
        source = producer(self, definition)
        assert isinstance(source, Monitor)
        return replace(source, every=0.05)

    monkeypatch.setattr(Broker, "producer", quick_checks)

    def server():
        return build_server(
            tmp_path / "conditions.db",
            types=site_checks.site_check_types(sites=[ORIGIN]),
            scheduler="local",
        )

    def client(url):
        return Client(url + "/mcp", extensions=[EventsClientExtension()])

    async def history(host):
        result = await host.call_tool(
            "list_events", {"plugin": "code-monitors", "name": "ready"}
        )
        return result.structured_content["events"]

    async def wait_for_count(host, count):
        while len(events := await history(host)) < count:
            await asyncio.sleep(0.01)
        assert len(events) == count
        return events

    async with asyncio.timeout(15):
        async with (
            serve(server().http_app()) as (url, _),
            client(url) as early,
            AsyncExitStack() as stack,
            asyncio.TaskGroup() as tasks,
        ):
            pending, _ = await next_push(early, "code-monitors", FILTER, stack, tasks)
            await early.call_tool(
                "create_json_monitor",
                {"name": "ready", "url": URL, "path": "/ready", "equals": True},
            )
            first = await pending
            assert first.data == {
                "name": "ready",
                "type": "json.matched",
                "payload": {"url": URL, "matched": True},
            }
            async with client(url) as late:
                fresh = await poll_events_mcp(
                    late, "code-monitors", FILTER, cursor=None
                )
                assert fresh.cursor is not None and not fresh.events
                [stored] = await history(late)
                assert stored["event_id"] == first.event_id
                assert stored["data"] == first.data

        async with serve(server().http_app()) as (url, _), client(url) as restarted:
            while True:
                detail = await restarted.call_tool(
                    "get_code_monitor", {"name": "ready"}
                )
                if (detail.structured_content.get("check") or {}).get("status") == "ok":
                    break
                await asyncio.sleep(0.01)
            assert not await history(restarted)

            ready = False
            cleared = (await wait_for_count(restarted, 1))[-1]
            assert cleared["data"]["type"] == "json.cleared"
            assert cleared["data"]["payload"]["matched"] is False
            ready = True
            matched = (await wait_for_count(restarted, 2))[-1]
            assert matched["data"] == first.data
            assert matched["event_id"] != first.event_id
