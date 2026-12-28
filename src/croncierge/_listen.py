"""Print a running server's events, whichever plugins they come from."""

import argparse
import asyncio
import json
import os
import sys
from contextlib import aclosing
from typing import Any
from urllib.parse import urlsplit

from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from fastmcp_events import (
    EventsClientExtension,
    EventSubscription,
    EventType,
    list_events,
    subscribe_events,
)
from mcp.shared.exceptions import MCPError

# Some plugins only accept a subscription with an agent's name.
AGENT = "croncierge-listen"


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
    try:
        asyncio.run(_listen(args.url, args.type, args.once))
    except KeyboardInterrupt:
        pass
    except Exception as exc:  # noqa: BLE001 - never print raw server errors or credentials
        while isinstance(exc, ExceptionGroup) and len(exc.exceptions) == 1:
            exc = exc.exceptions[0]
        if isinstance(exc, MCPError):
            parser.exit(1, f"Cannot listen. {exc.error.message}\n")
        parser.exit(
            1,
            f"Cannot listen ({type(exc).__name__}). "
            "Check the running server, its MCP URL, and CRONCIERGE_TOKEN if required.\n",
        )


def _everything(event: EventType, types: list[str] | None) -> dict[str, Any] | None:
    """The arguments that ask for all of a plugin's events, going by its own schema.
    None if it needs an argument that only its author knows."""
    offered: dict[str, Any] = {"all": True, "agent": AGENT, "types": types}
    takes = event.input_schema.get("properties", {})
    required = set(event.input_schema.get("required", []))
    if not required <= offered.keys():
        return None
    return {
        key: value
        for key, value in offered.items()
        if value and key in takes and (key != "agent" or key in required)
    }


async def _listen(url: str, types: list[str] | None, once: bool) -> None:
    transport = StreamableHttpTransport(url, auth=os.getenv("CRONCIERGE_TOKEN"))
    async with Client(transport, extensions=[EventsClientExtension()]) as client:
        subscriptions: dict[str, EventSubscription] = {}
        for event in await list_events(client):
            arguments = _everything(event, types)
            if arguments is None:
                _say(f"Skipping {event.name}, which can't be followed as a whole.")
                continue
            subscriptions[event.name] = subscribe_events(
                client, event.name, arguments, delivery="push"
            )
        if not subscriptions:
            _say("This server has no events to listen to.")
            return

        tasks: list[asyncio.Task[None]] = []

        async def receive(subscription: EventSubscription) -> None:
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
                        for task in tasks:
                            if task is not asyncio.current_task():
                                task.cancel()
                        return

        async with asyncio.TaskGroup() as group:
            tasks += [group.create_task(receive(s)) for s in subscriptions.values()]
            # FastMCP sets the cursor on the stream's activation frame. Checking
            # local state here avoids a race with an immediate first publication.
            async with asyncio.timeout(30):
                while any(
                    each.cursor is None and not task.done()
                    for each, task in zip(subscriptions.values(), tasks, strict=True)
                ):
                    await asyncio.sleep(0.01)
            if types:
                _say(f"Listening for {', '.join(types)}")
            else:
                _say(f"Listening for every event from {', '.join(subscriptions)}")


def _say(text: str) -> None:
    print(text, file=sys.stderr, flush=True)
