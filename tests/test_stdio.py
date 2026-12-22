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


async def test_a_second_stdio_process_cannot_compete_for_the_same_agenda(
    tmp_path, monkeypatch
):
    monkeypatch.delenv("CRONCIERGE_TOKEN", raising=False)
    args = ["-m", "croncierge.cli", "--stdio", "--db", str(tmp_path / "shared.db")]

    def host():
        return Client(
            StdioTransport(command=sys.executable, args=args, keep_alive=False)
        )

    async with asyncio.timeout(45), host() as first:
        original = await first.call_tool(
            "create_schedule", {"name": "alarm", "when": "in 2h"}
        )
        second = await asyncio.create_subprocess_exec(
            sys.executable,
            *args,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            _, err = await asyncio.wait_for(second.communicate(b""), 15)
        finally:
            if second.returncode is None:
                second.kill()
                await second.wait()
        assert second.returncode != 0
        assert b"already" in err and b"HTTP" in err
        assert len((await first.call_tool("list_schedules", {})).data) == 1

    async with host() as replacement:
        listed = await replacement.call_tool("list_schedules", {})
        assert listed.structured_content["result"] == [
            original.structured_content["schedule"]
        ]
