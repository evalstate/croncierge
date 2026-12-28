"""The broker's storage contract. Each method owns its whole transaction."""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from fastmcp_events.log import LogRead
from pydantic import AwareDatetime, BaseModel

from .definitions import Definition
from .events import Event
from .models import Context


class StoredEvent(BaseModel):
    event_id: str
    timestamp: AwareDatetime
    data: Event


@dataclass(frozen=True)
class Outgoing:
    """An event from a clock or a monitor, on its way to FastMCP."""

    amenity: str
    event: StoredEvent
    forwarded: bool = False


class History(BaseModel):
    events: list[StoredEvent]
    next_cursor: str | None


class Store(Protocol):
    """Synchronous operations run in worker threads. Support concurrent callers."""

    def own_timer(self) -> AbstractContextManager[None]: ...
    def install(
        self,
        definitions: list[Definition],
    ) -> list[Definition]:
        """Check bound source identities and attach all declarations atomically.

        Never forget a completed clock that was declared in Python.
        Return the saved instances in declaration order.
        """
        ...

    def create(
        self, definition: Definition, *, preview: bool = False
    ) -> Definition: ...
    def replace(self, previous: Definition, updated: Definition) -> Definition: ...
    def get(self, name: str, *, expected_id: str | None = None) -> Definition: ...
    def list_feeds(self) -> list[Definition]: ...
    def delete(self, name: str, *, expected_id: str | None = None) -> bool: ...
    def tick(self, now: datetime) -> tuple[int, datetime | None]:
        """Fire due clocks and complete feeds that have reached stop_at. Commit each
        event for take together with the clock's next deadline."""
        ...

    def take(self) -> list[Outgoing]:
        """Remove and return what clocks and monitors sent, oldest first. The server
        gives it to FastMCP, so nothing else keeps these events."""
        ...

    def publish(
        self,
        name: str,
        message: str,
        *,
        context: Context | None = None,
        from_: str | None = None,
        to: list[str] | None = None,
        now: datetime,
        event_id: str | None = None,
        expected_id: str | None = None,
    ) -> StoredEvent:
        """Store a message as a thread of its own."""
        ...

    def history(
        self,
        name: str,
        *,
        now: datetime,
        limit: int = 50,
        after: str | None = None,
        expected_id: str | None = None,
    ) -> History: ...
    def delete_event(
        self, name: str, event_id: str, *, expected_id: str | None = None
    ) -> bool: ...
    def position(self, definition: Definition) -> str | None: ...
    def record(
        self,
        definition: Definition,
        items: Mapping[str, Event],
        *,
        previous: str | None,
        position: str | None,
        now: datetime,
        forwarded: bool = False,
        done: bool = False,
    ) -> bool:
        """Commit a batch for take and advance its upstream checkpoint together. False if stale.
        With done, also mark the feed completed at now. Complete it as well once it
        has sent stop_n events, and drop the rest of that batch."""
        ...

    def head(self) -> str: ...
    def read(self, cursor: str, *, count: int, now: datetime) -> LogRead:
        """Read events of every feed after a cursor, except what take returns. group in
        an event's data can say which amenity it belongs to: channel or an amenity's
        name."""
        ...
