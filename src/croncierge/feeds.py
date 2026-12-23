"""A poll function returns the next source cursor and the events that led to it."""

from __future__ import annotations

import asyncio
import inspect
import math
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field

from fastmcp_events import EventFeed, EventsExtension
from fastmcp_events.log import InMemoryEventLog
from pydantic import BaseModel, TypeAdapter

from .messages import MESSAGE_EVENT, Message
from .models import Topic
from .store import SQLiteBook


@dataclass(frozen=True)
class Batch:
    """One successful poll. Keys are stable identifiers in the upstream source."""

    cursor: str
    events: Mapping[str, BaseModel] = field(default_factory=dict)


Poll = Callable[[str | None], Awaitable[Batch | None]]


@dataclass(frozen=True)
class Feed:
    """Run one poller per server. All subscribers share its upstream position."""

    name: str
    every: float
    poll: Poll
    model: type[BaseModel] = Message

    def __post_init__(self) -> None:
        TypeAdapter(Topic).validate_python(self.name)
        if self.name in (MESSAGE_EVENT, "schedule.fired"):
            raise ValueError(f"Reserved feed name: {self.name}")
        if (
            isinstance(self.every, bool)
            or not math.isfinite(self.every)
            or self.every <= 0
        ):
            raise ValueError("Feed interval must be positive and finite.")
        if not inspect.iscoroutinefunction(self.poll):
            raise TypeError("A feed needs an async poll function.")

    def install(self, events: EventsExtension) -> None:
        if self.model is not Message:
            events.event(self.name)(self.model)

        async def run(source: EventFeed) -> None:
            while True:
                batch = await self.poll(source.position)
                if batch is not None and batch.cursor != source.position:
                    await self._emit(events, batch)
                    await source.save_position(batch.cursor)
                await asyncio.sleep(self.every)

        # FastMCP keys a source's checkpoint and supervisor by function name.
        run.__name__ = self.name
        events.source(run)

    async def _emit(self, events: EventsExtension, batch: Batch) -> None:
        if not isinstance(batch.cursor, str) or not batch.cursor:
            raise ValueError("Provide a nonempty string cursor for a new batch.")
        # Validate the whole batch before emitting even the first item. A feed
        # can only publish its declared type, never another source's events.
        for key, data in batch.events.items():
            if not isinstance(key, str) or not key or type(data) is not self.model:
                raise ValueError(f"Invalid event in feed {self.name}.")
        for key, data in batch.events.items():
            await events.emit(data, event_id=f"{self.name}:{key}")


def feed(
    name: str, *, every: float, model: type[BaseModel] = Message
) -> Callable[[Poll], Feed]:
    """Check an upstream source every N seconds. Return None if unchanged."""

    def register(poll: Poll) -> Feed:
        return Feed(name=name, every=every, poll=poll, model=model)

    return register


class FeedLog(InMemoryEventLog):
    """Keep the source cursor on disk. Subscriber replay stays in memory.

    SQLiteBook.own_timer already excludes a second server for this agenda,
    so the native in-process FastMCP source lease is sufficient.
    """

    def __init__(self, store: SQLiteBook):
        super().__init__()
        self.store = store

    async def source_position(self, source: str) -> str | None:
        return await asyncio.to_thread(self.store.feed_position, source)

    async def save_source_position(self, source: str, position: str) -> None:
        await asyncio.to_thread(self.store.save_feed_position, source, position)
