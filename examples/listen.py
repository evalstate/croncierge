"""Listen to live events from a running Croncierge server until Ctrl+C."""

import argparse
import asyncio
import os

from fastmcp import Client
from fastmcp_events import EventsClientExtension, subscribe_events


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8765/mcp")
    parser.add_argument(
        "--feed", action="append", help="Match a feed name. Repeat to add more."
    )
    parser.add_argument("--type", action="append", help="Match a logical event type.")
    parser.add_argument("--kind", action="append", help="Match payload.kind.")
    args = parser.parse_args()
    filters = {
        key: value
        for key, value in (
            ("feeds", args.feed),
            ("types", args.type),
            ("kinds", args.kind),
        )
        if value
    } or {"all": True}

    async with Client(
        args.url,
        auth=os.getenv("CRONCIERGE_TOKEN"),
        extensions=[EventsClientExtension()],
    ) as client:
        print(
            f"Connected to {args.url}. Opening a push stream for {filters}.",
            flush=True,
        )
        async for event in subscribe_events(
            client, "feed.event", filters, delivery="push"
        ):
            print(
                event.model_dump_json(by_alias=True, exclude_none=True, indent=2),
                flush=True,
            )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
