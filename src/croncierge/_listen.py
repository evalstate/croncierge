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
from fastmcp_events import EventsClientExtension, subscribe_events
from mcp.shared.exceptions import MCPError

from ._builtin import AMENITIES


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
    known = AMENITIES.get(args.amenity)
    filters: dict[str, object] = {
        key: value
        for key, value in (
            ("agent", args.agent),
            (known().follow if known else "names", args.names),
            ("types", args.type),
            ("kinds", args.kind),
            ("labels", args.label),
            ("threads", args.thread),
            ("all", args.all),
        )
        if value
    }
    try:
        asyncio.run(_listen(args.url, args.amenity, filters, args.once))
    except KeyboardInterrupt:
        pass
    except MCPError as exc:
        # The server says which arguments this amenity takes.
        parser.exit(1, f"Cannot listen for {args.amenity}. {exc.error.message}\n")
    except Exception as exc:  # noqa: BLE001 - never print raw server errors or credentials
        parser.exit(
            1,
            f"Cannot listen for {args.amenity} ({type(exc).__name__}). "
            "Check the running server, its MCP URL, and CRONCIERGE_TOKEN if required.\n",
        )


async def _listen(url: str, amenity: str, filters: dict, once: bool) -> None:
    transport = StreamableHttpTransport(url, auth=os.getenv("CRONCIERGE_TOKEN"))
    async with Client(transport, extensions=[EventsClientExtension()]) as client:
        subscription = subscribe_events(client, amenity, filters, delivery="push")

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
                    f"Listening for {amenity} over MCP push {json.dumps(filters)}",
                    file=sys.stderr,
                    flush=True,
                )
