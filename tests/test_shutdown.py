"""Interrupt a running CLI with a pending alarm, then reopen the same database."""

import asyncio
import os
import signal
import socket
import sys
from contextlib import asynccontextmanager

import pytest
from fastmcp import Client
from fastmcp_events import EventsClientExtension, poll_events_mcp

from croncierge import FEED_EVENT


@asynccontextmanager
async def running_server(tmp_path):
    env = {k: v for k, v in os.environ.items() if not k.startswith("CRONCIERGE_")}
    env.update(CRONCIERGE_TOKEN="shutdown-test", NO_PROXY="127.0.0.1")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    server = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "croncierge.cli",
        "--db",
        "agenda.db",
        "--port",
        str(port),
        env=env,
        cwd=tmp_path,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    try:
        async with asyncio.timeout(30):
            while server.returncode is None:
                try:
                    _, writer = await asyncio.open_connection("127.0.0.1", port)
                except OSError:
                    await asyncio.sleep(0.05)
                    continue
                writer.close()
                await writer.wait_closed()
                break
            else:
                pytest.fail((await server.communicate())[0].decode())
            async with Client(
                f"http://127.0.0.1:{port}/mcp",
                auth="shutdown-test",
                extensions=[EventsClientExtension()],
            ) as client:
                yield client
    finally:
        if server.returncode is None:
            server.send_signal(signal.SIGINT)
            try:
                output, _ = await asyncio.wait_for(server.communicate(), 15)
            except TimeoutError:
                server.kill()
                await server.wait()
                raise
            assert b"Traceback" not in output, output.decode()
            assert server.returncode == 0


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX terminal signals")
async def test_ctrl_c_is_quiet_and_preserves_future_alarms(tmp_path):
    async with running_server(tmp_path) as client:
        result = await client.call_tool(
            "create_feed",
            {"name": "review", "type": "clock", "config": {"when": "in 30m"}},
        )
    async with running_server(tmp_path) as restarted:
        listing = await restarted.call_tool("list_feeds", {})
        [summary] = listing.structured_content["result"]
        assert summary["name"] == "review"
        assert summary["status"] == "active"
        assert summary["next_at"] == result.structured_content["next_at"]


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX terminal signals")
async def test_restart_materializes_overdue_clock_and_replays_same_durable_event(
    tmp_path,
):
    filters = {"feeds": ["review"]}
    async with running_server(tmp_path) as client:
        cursor = (await poll_events_mcp(client, FEED_EVENT, filters)).cursor
        result = await client.call_tool(
            "create_feed",
            {"name": "review", "type": "clock", "config": {"when": "in 2s"}},
        )
        history = await client.call_tool("list_events", {"feed": "review"})
        assert history.structured_content["events"] == []
    await asyncio.sleep(2.1)
    async with running_server(tmp_path) as restarted:
        async with asyncio.timeout(10):
            while True:
                page = await poll_events_mcp(
                    restarted, FEED_EVENT, filters, cursor=cursor
                )
                if page.events:
                    break
                await asyncio.sleep(0.05)
        [event] = page.events
        assert (
            event.data["payload"]["scheduled_for"]
            == result.structured_content["next_at"]
        )
    async with running_server(tmp_path) as restarted:
        replay = await poll_events_mcp(restarted, FEED_EVENT, filters, cursor=cursor)
        assert replay.events == [event]
        followup = await poll_events_mcp(
            restarted, FEED_EVENT, filters, cursor=replay.cursor
        )
        assert followup.events == []
        assert not (await poll_events_mcp(restarted, FEED_EVENT, filters)).events
        history = await restarted.call_tool("list_events", {"feed": "review"})
        assert [item["event_id"] for item in history.structured_content["events"]] == [
            event.event_id
        ]
