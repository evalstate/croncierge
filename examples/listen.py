"""Listen to live callbacks from a running Croncierge server until Ctrl+C."""

import argparse
import asyncio
import os

from fastmcp import Client
from fastmcp_events import EventsClientExtension, subscribe_events


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8765/mcp")
    parser.add_argument("--topic")
    parser.add_argument("--schedule-id")
    args = parser.parse_args()
    filters = {}
    if args.topic:
        filters["topic"] = args.topic
    if args.schedule_id:
        filters["schedule_id"] = args.schedule_id

    async with Client(
        args.url,
        auth=os.getenv("CRONCIERGE_TOKEN"),
        extensions=[EventsClientExtension()],
    ) as client:
        print(
            f"Connected to {args.url}. Opening a push stream for {filters or 'all schedules'}.",
            flush=True,
        )
        async for event in subscribe_events(
            client, "schedule.fired", filters, delivery="push"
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
