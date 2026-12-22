"""Watch a real MCP callback cross two loopback servers. Run with uv run demo.py."""

import argparse
import asyncio
import json
import os
import secrets
import signal
import socket
import sys
import tempfile
import webbrowser
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit

import httpx2
import uvicorn
from fastmcp import Client
from starlette.applications import Starlette
from starlette.middleware.trustedhost import TrustedHostMiddleware
from starlette.responses import FileResponse, HTMLResponse, Response, StreamingResponse
from starlette.routing import Route

from examples.worker import run

EXAMPLES = Path(__file__).resolve().parent / "examples"
LOCAL = "127.0.0.1"
NOTE = "Review the smoke test results for release 2.8."


def loopback(value: str) -> str:
    url = urlsplit(value)
    if (
        url.scheme != "http"
        or url.hostname not in {LOCAL, "localhost", "::1"}
        or url.username is not None
        or url.query
        or url.fragment
    ):
        raise argparse.ArgumentTypeError(
            "Use a loopback HTTP endpoint such as http://127.0.0.1:8765/mcp"
        )
    return value


@asynccontextmanager
async def process(args: list[str], *, token: str | None = None):
    """Launch a real MCP process, then prove that tools/list works on its port."""
    with socket.socket() as sock:
        sock.bind((LOCAL, 0))
        port = sock.getsockname()[1]
    url = f"http://{LOCAL}:{port}/mcp"
    env = {k: v for k, v in os.environ.items() if not k.startswith("CRONCIERGE_")}
    if token:
        env["INBOX_TOKEN"] = token
    with tempfile.TemporaryFile() as logs:
        child = await asyncio.create_subprocess_exec(
            sys.executable, *args, str(port), env=env, stdout=logs, stderr=logs
        )
        try:
            async with asyncio.timeout(35):
                while child.returncode is None:
                    try:
                        _, writer = await asyncio.open_connection(LOCAL, port)
                    except OSError:
                        await asyncio.sleep(0.05)
                        continue
                    writer.close()
                    await writer.wait_closed()
                    break
                else:
                    logs.seek(0)
                    raise RuntimeError(logs.read().decode(errors="replace")[-1500:])
                async with Client(url, auth=token) as client:
                    tools = [t.name for t in await client.list_tools()]
            yield {"url": url, "pid": child.pid, "tools": tools}
        finally:
            if child.returncode is None:
                child.terminate()
                try:
                    await asyncio.wait_for(child.wait(), timeout=5)
                except TimeoutError:
                    child.kill()
                    await child.wait()


class Desk:
    """A local observer. Only the worker talks to both MCP servers."""

    def __init__(self, scheduler, inbox, token, args):
        self.scheduler = scheduler
        self.inbox = inbox
        self.token = token
        self.args = args
        self.cancel = asyncio.Event()
        self.task = None
        self.trace = []
        self.changed = asyncio.Event()
        self.report(
            "ready",
            scheduler=scheduler,
            inbox=inbox,
            seconds=args.delay,
            note=args.note,
        )

    def report(self, stage, **data):
        record = {
            "stage": stage,
            "at": datetime.now(UTC).isoformat(timespec="milliseconds"),
            **data,
        }
        if stage == "start":
            self.trace = self.trace[:1]
        self.trace.append(record)
        self.changed.set()
        self.changed = asyncio.Event()
        if self.args.once:
            print(json.dumps(record), flush=True)
        else:
            print(
                f"{record['at'][11:23]} UTC   {stage:<10} {data.get('path', data.get('reason', ''))}",
                flush=True,
            )

    async def execute(self, note, seconds):
        self.cancel.clear()
        self.report("start", note=note, seconds=seconds)
        try:
            await run(
                self.scheduler["url"],
                self.inbox["url"],
                self.token,
                self.args.output,
                note,
                seconds,
                self.cancel,
                self.report,
            )
        except Exception as exc:
            cause = exc
            while isinstance(cause, BaseExceptionGroup):
                cause = cause.exceptions[0]
            self.report("failed", reason=str(cause) or type(cause).__name__)
            if self.args.once:
                raise

    async def stream(self, request):
        async def updates():
            while True:
                changed = self.changed
                yield "data: " + json.dumps(self.trace) + "\n\n"
                await changed.wait()

        return StreamingResponse(
            updates(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-store"},
        )

    async def command(self, request):
        if request.headers.get("origin") != str(request.base_url).rstrip("/"):
            return Response(status_code=403)
        if self.task and self.trace[-1]["stage"] in {"saved", "cancelled", "failed"}:
            await self.task
        busy = self.task is not None and not self.task.done()
        if request.method == "DELETE":
            if not busy or self.trace[-1]["stage"] != "exit":
                return Response(status_code=409)
            self.cancel.set()
        else:
            if request.headers.get("content-type") != "application/json":
                return Response(status_code=415)
            try:
                data = await request.json()
                note, seconds = data["note"], data["seconds"]
            except (ValueError, TypeError, KeyError):
                return Response(status_code=400)
            if not isinstance(note, str) or not note.strip() or len(note) > 240:
                return Response(status_code=400)
            if type(seconds) is not int or not 2 <= seconds <= 120:
                return Response(status_code=400)
            if self.task is not None and not self.task.done():
                return Response(status_code=409)
            self.task = asyncio.create_task(self.execute(note, seconds))
        return Response(status_code=202)


async def viewer(desk):
    async def bell(request):
        return FileResponse(EXAMPLES / "bell.svg", media_type="image/svg+xml")

    async def index(request):
        return HTMLResponse(
            (EXAMPLES / "viewer.html").read_text(encoding="utf-8"),
            headers={
                "Content-Security-Policy": "default-src 'self'; frame-ancestors 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'",
                "Cache-Control": "no-store",
            },
        )

    app = Starlette(
        routes=[
            Route("/", index),
            Route("/bell.svg", bell),
            Route("/trace", desk.stream),
            Route("/call", desk.command, methods=["POST", "DELETE"]),
        ]
    )
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=[LOCAL])
    with socket.socket() as sock:
        sock.bind((LOCAL, 0))
        # Accept connections as soon as the terminal or browser sees the URL.
        sock.listen()
        url = f"http://{LOCAL}:{sock.getsockname()[1]}"
        config = uvicorn.Config(
            app, log_level="error", access_log=False, timeout_graceful_shutdown=2
        )
        runner = uvicorn.Server(config)
        print(
            f"\n  Open {url} to schedule a callback. Press Ctrl+C to stop.\n",
            flush=True,
        )
        if not desk.args.no_open:
            asyncio.get_running_loop().run_in_executor(None, webbrowser.open, url)
        try:
            await runner.serve(sockets=[sock])
        finally:
            if desk.task and not desk.task.done():
                desk.task.cancel()
                await asyncio.gather(desk.task, return_exceptions=True)


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--url", type=loopback, help="Connect to an existing local Croncierge endpoint."
    )
    parser.add_argument(
        "--no-open",
        action="store_true",
        help="Print the viewer URL without opening a browser.",
    )
    parser.add_argument(
        "--once", action="store_true", help="Run once, print JSON Lines and exit."
    )
    parser.add_argument(
        "--note", default=NOTE, help="A short note to pass through the callback."
    )
    parser.add_argument(
        "--delay", type=int, default=8, help="Delay in seconds, from 2 to 120."
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path(".croncierge/demo"),
        help="Local receipt directory.",
    )
    args = parser.parse_args()
    if not 2 <= args.delay <= 120 or not args.note.strip() or len(args.note) > 240:
        parser.error(
            "Use a delay of 2 to 120 seconds and a note of 1 to 240 characters."
        )
    args.output = args.output.resolve()
    if not args.once:
        print("Connecting to Croncierge and starting a local review inbox…", flush=True)
    os.environ["NO_PROXY"] = "127.0.0.1,localhost,::1"
    with tempfile.TemporaryDirectory() as tmp:
        async with AsyncExitStack() as stack:
            if args.url:
                async with httpx2.AsyncClient(trust_env=False) as http:
                    status = (await http.post(args.url, json={})).status_code
                async with Client(
                    args.url, auth=os.getenv("CRONCIERGE_TOKEN")
                ) as client:
                    scheduler = {
                        "url": args.url,
                        "unauthenticated_status": status,
                        "tools": [t.name for t in await client.list_tools()],
                    }
            else:
                os.environ.pop("CRONCIERGE_TOKEN", None)
                scheduler = await stack.enter_async_context(
                    process(
                        [
                            "-m",
                            "croncierge.cli",
                            "--db",
                            str(Path(tmp) / "agenda.db"),
                            "--port",
                        ]
                    )
                )
            token = secrets.token_urlsafe()
            inbox = await stack.enter_async_context(
                process([str(EXAMPLES / "inbox.py"), str(args.output)], token=token)
            )
            if not args.once:
                print(
                    "  Croncierge  ",
                    scheduler["url"],
                    "\n  Review inbox",
                    inbox["url"],
                    flush=True,
                )
            desk = Desk(scheduler, inbox, token, args)
            if args.once:
                await desk.execute(args.note, args.delay)
            else:
                await viewer(desk)


if __name__ == "__main__":
    # Let both SIGTERM and Ctrl+C unwind the subprocess context managers.
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
