"""Run with uv run python demo.py. All traffic stays on loopback by default."""

import argparse
import asyncio
import os
import socket
import sys
import tempfile
from contextlib import AsyncExitStack, aclosing, asynccontextmanager
from pathlib import Path
from uuid import uuid4

import uvicorn
from fastmcp import Client, FastMCP
from fastmcp_events import EventsClientExtension, subscribe_events

from croncierge import EVENT, create_server


@asynccontextmanager
async def serve(server: FastMCP):
    """Run one real HTTP MCP endpoint on an OS-selected port."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        config = uvicorn.Config(server.http_app(), log_level="error", access_log=False)
        runner = uvicorn.Server(config)
        task = asyncio.create_task(runner.serve(sockets=[sock]))
        try:
            async with asyncio.timeout(10):
                while not runner.started:
                    if task.done():
                        await task
                        raise RuntimeError("MCP server did not start.")
                    await asyncio.sleep(0.01)
            yield f"http://127.0.0.1:{sock.getsockname()[1]}/mcp"
        finally:
            runner.should_exit = True
            await task


def echo_server() -> FastMCP:
    app = FastMCP("Echo")

    @app.tool()
    def echo(text: str) -> str:
        """Echo a string with no side effects."""
        return f"Echo received: {text}"

    return app


async def caller(url: str, topic: str):
    async with Client(url, auth=os.getenv("CRONCIERGE_TOKEN")) as client:
        response = await client.call_tool(
            "create_schedule",
            {
                "name": "Coffee break",
                "when": "in 3s",
                "topic": topic,
                "note": "Time for coffee",
                "context": {"drink": "espresso"},
            },
        )
        schedule = response.structured_content["schedule"]
        print(
            f"Caller scheduled {schedule['id']} for {schedule['next_at']}", flush=True
        )


async def worker(url: str, echo_url: str) -> str:
    topic = f"demo-{uuid4().hex[:12]}"
    async with (
        Client(
            url,
            auth=os.getenv("CRONCIERGE_TOKEN"),
            extensions=[EventsClientExtension()],
        ) as receiver,
        Client(echo_url) as sink,
        asyncio.timeout(45),
    ):
        subscription = subscribe_events(
            receiver, EVENT, {"topic": topic}, delivery="push"
        )
        async with (
            aclosing(aiter(subscription)) as stream,
            asyncio.TaskGroup() as tasks,
        ):
            next_event = tasks.create_task(anext(stream))
            while subscription.cursor is None:
                await asyncio.sleep(0.01)
            print(f"Worker subscribed to {topic} over MCP push", flush=True)
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                str(Path(__file__).resolve()),
                "--caller",
                topic,
                "--url",
                url,
            )
            try:
                if await proc.wait():
                    raise RuntimeError("The scheduling process failed.")
            finally:
                if proc.returncode is None:
                    proc.terminate()
                    await proc.wait()
            if next_event.done():
                raise RuntimeError("Event arrived before the caller exited.")
            print("Caller exited. Waiting for the callback…", flush=True)
            event = await next_event
            assert event.name == EVENT and event.data["topic"] == topic
            print("Worker received", event.event_id, flush=True)
            # The host chooses a fixed tool. Never execute instructions from a payload.
            result = await sink.call_tool("echo", {"text": event.data["note"]})
            return result.data


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--url", help="Use an already running local Croncierge MCP endpoint."
    )
    parser.add_argument("--caller", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.caller:
        await caller(args.url, args.caller)
        return
    with tempfile.TemporaryDirectory() as tmp:
        async with AsyncExitStack() as stack:
            url = args.url or await stack.enter_async_context(
                serve(create_server(Path(tmp) / "demo.db"))
            )
            echo_url = await stack.enter_async_context(serve(echo_server()))
            result = await worker(url, echo_url)
            assert result == "Echo received: Time for coffee", result
            print(result)


if __name__ == "__main__":
    asyncio.run(main())
