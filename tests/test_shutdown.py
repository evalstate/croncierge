"""Interrupt a running CLI with a pending alarm, then reopen the same database."""

import asyncio
import os
import signal
import socket
import sys
from contextlib import asynccontextmanager

import pytest
from fastmcp import Client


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
                f"http://127.0.0.1:{port}/mcp", auth="shutdown-test"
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
            "create_schedule", {"name": "Review", "when": "in 30m"}
        )
        saved = result.structured_content["schedule"]
    async with running_server(tmp_path) as restarted:
        listing = await restarted.call_tool("list_schedules", {})
        assert listing.structured_content["result"] == [saved]
