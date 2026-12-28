"""A command-line MCP client for inspecting live events."""

import argparse
import asyncio
import json
import os
import sys
from contextlib import aclosing
from urllib.parse import urlsplit

from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from fastmcp_events import EventsClientExtension, list_events, subscribe_events
from mcp.shared.exceptions import MCPError

from .events import FOLLOW


def run(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    try:
        url = urlsplit(args.url)
        local = url.hostname in {"127.0.0.1", "localhost", "::1"}
        if (
            not url.hostname
            or url.username is not None
            or url.query
            or url.fragment
            or not (url.scheme == "https" or (local and url.scheme == "http"))
        ):
            raise ValueError
    except ValueError:
        parser.error(
            "Use an HTTPS or loopback HTTP server URL without credentials or query parameters."
        )
    filters: dict[str, object] = {
        key: value
        for key, value in (
            ("agent", args.agent),
            ("types", args.type),
            ("kinds", args.kind),
            ("labels", args.label),
            ("threads", args.thread),
            ("all", args.all),
        )
        if value
    }
    try:
        asyncio.run(_listen(args.url, args.plugin, args.names, filters, args.once))
    except KeyboardInterrupt:
        pass
    except Exception as exc:  # noqa: BLE001 - never print raw server errors or credentials
        while isinstance(exc, ExceptionGroup) and len(exc.exceptions) == 1:
            exc = exc.exceptions[0]
        if isinstance(exc, MCPError):
            # The server says which arguments this plugin takes.
            parser.exit(1, f"Cannot listen for {args.plugin}. {exc.error.message}\n")
        parser.exit(
            1,
            f"Cannot listen for {args.plugin} ({type(exc).__name__}). "
            "Check the running server, its MCP URL, and CRONCIERGE_TOKEN if required.\n",
        )


async def _follow(client: Client, plugin: str) -> str:
    """What this plugin's subscription calls its list of names, such as channels."""
    for event in await list_events(client):
        if event.name == plugin:
            return (event.meta or {}).get(FOLLOW, "names")
    return "names"


async def _listen(
    url: str, plugin: str, names: list[str], filters: dict, once: bool
) -> None:
    transport = StreamableHttpTransport(url, auth=os.getenv("CRONCIERGE_TOKEN"))
    async with Client(transport, extensions=[EventsClientExtension()]) as client:
        if names:
            filters = {**filters, await _follow(client, plugin): names}
        subscription = subscribe_events(client, plugin, filters, delivery="push")

        async def receive() -> None:
            async with aclosing(aiter(subscription)) as stream:
                async for event in stream:
                    envelope = event.model_dump(
                        mode="json", by_alias=True, exclude_none=True
                    )
                    print(
                        json.dumps(envelope, indent=2 if sys.stdout.isatty() else None),
                        flush=True,
                    )
                    if once:
                        return

        async with asyncio.TaskGroup() as tasks:
            listener = tasks.create_task(receive())
            # FastMCP sets the cursor on the stream's activation frame. Checking
            # local state here avoids a race with an immediate first publication.
            async with asyncio.timeout(30):
                while subscription.cursor is None and not listener.done():
                    await asyncio.sleep(0.01)
            if subscription.cursor is not None:
                print(
                    f"Listening for {plugin} over MCP push {json.dumps(filters)}",
                    file=sys.stderr,
                    flush=True,
                )
