"""An interruptible deadline timer, independent of any client connection."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime

from fastmcp import FastMCP

logger = logging.getLogger(__name__)
Tick = Callable[[datetime, datetime], Awaitable[datetime | None]]


class Timer:
    def __init__(self, tick: Tick):
        self.tick = tick
        self.changed = asyncio.Event()

    @asynccontextmanager
    async def lifespan(self, server: FastMCP) -> AsyncGenerator[dict, None]:
        async with asyncio.TaskGroup() as tasks:
            worker = tasks.create_task(self.run(datetime.now(UTC)))
            try:
                yield {}
            finally:
                worker.cancel()

    async def run(self, started_at: datetime) -> None:
        while True:
            # Clear before reading so a concurrent earlier insert can't be lost.
            self.changed.clear()
            try:
                deadline = await self.tick(datetime.now(UTC), started_at)
            except Exception:
                logger.exception("Croncierge timer failed. Retrying in one second.")
                delay = 1.0
            else:
                delay = None
                if deadline is not None:
                    # Recheck the wall clock periodically after suspend or a clock step.
                    delay = min(60.0, (deadline - datetime.now(UTC)).total_seconds())
                    if delay <= 0:
                        await asyncio.sleep(0)
                        continue
            try:
                await asyncio.wait_for(self.changed.wait(), timeout=delay)
            except TimeoutError:
                pass
