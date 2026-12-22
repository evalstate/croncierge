"""Run the installed CLI as a child process and interrupt a distant deadline."""

import asyncio
import sys
from contextlib import aclosing

from fastmcp import Client
from fastmcp.client.transports import StdioTransport
from fastmcp_events import EventsClientExtension, subscribe_events

from croncierge import EVENT


async def test_stdio_new_alarm_preempts_long_wait(tmp_path, monkeypatch):
    monkeypatch.delenv("CRONCIERGE_TOKEN", raising=False)
    transport = StdioTransport(
        command=sys.executable,
        args=["-m", "croncierge.cli", "--stdio", "--db", str(tmp_path / "db.sqlite")],
        keep_alive=False,
    )
    async with (
        asyncio.timeout(45),
        Client(transport, extensions=[EventsClientExtension()]) as client,
    ):
        await client.call_tool("create_schedule", {"name": "later", "when": "in 12h"})
        stream = subscribe_events(client, EVENT, delivery="push")
        async with aclosing(aiter(stream)) as events, asyncio.TaskGroup() as tasks:
            received = tasks.create_task(anext(events))
            while stream.cursor is None:
                await asyncio.sleep(0.01)
            await client.call_tool(
                "create_schedule", {"name": "sooner", "when": "in 1s"}
            )
            event = await received
            assert event.data["name"] == "sooner"
