"""Bridge FastMCP's event log API to the transactions that commit broker events."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

from fastmcp_events.extension import Event
from fastmcp_events.log import EventLog, LogRead

from .events import FeedEvent, Published
from .feeds import FEED_EVENT
from .messages import MESSAGE_EVENT
from .runtime import commit
from .storage import Store


class BrokerLog(EventLog):
    """One shared log for feed.event and amenity events. A write wakes all connected streams."""

    def __init__(
        self,
        store: Store,
        *,
        publish: Callable[..., object] | None = None,
        on_append: Callable[[], None] | None = None,
    ):
        self.store = store
        self.publish = publish or self._store_message
        self.on_append = on_append or self.notify
        self._changed = asyncio.Event()

    def _store_message(
        self, name: str, message: str, *, in_reply_to: str | None = None, **options: Any
    ) -> object:
        if in_reply_to is not None:
            raise ValueError("Replies need a message board.")
        return self.store.publish(name, message, now=datetime.now(UTC), **options)

    def notify(self) -> None:
        """Call on the server event loop after a successful write transaction."""
        changed, self._changed = self._changed, asyncio.Event()
        changed.set()

    async def head(self, name: str) -> str:
        return await asyncio.to_thread(self.store.head)

    async def read(self, name: str, cursor: str, *, count: int) -> LogRead:
        page = await asyncio.to_thread(
            self.store.read, cursor, count=count, now=datetime.now(UTC)
        )
        if name == FEED_EVENT:
            return page
        # An amenity's own event type reads the same log, so cursors and event IDs
        # match. An aggregate's copy would deliver the event a second time.
        entries = [
            (after, replace(event, data=event.data["payload"]))
            for after, event in page.entries
            if event.data["type"] == name and event.data.get("source") is None
        ]
        return replace(page, entries=entries)

    async def wait(self, name: str, cursor: str | None, timeout: float) -> bool:
        # Snapshot before reading the head. A commit between the SELECT and
        # wait() sets this same event, even if nobody was waiting at the time.
        changed = self._changed
        if cursor is not None and cursor != await self.head(name):
            return True
        try:
            async with asyncio.timeout(timeout):
                await changed.wait()
        except TimeoutError:
            return changed.is_set()
        return True

    async def append(self, name: str, event: Event) -> None:
        # A programmatic EventsExtension.emit() has the same permissions as an
        # MCP publisher. Clocks and producers commit with their state in Store.
        if name != FEED_EVENT:
            raise ValueError("Send an amenity's events from a transaction.")
        data = FeedEvent.model_validate(event.data)
        if data.type != MESSAGE_EVENT or data.source is not None:
            raise ValueError("Only direct channel messages can be published.")
        message = Published.model_validate(data.payload)
        await commit(
            self.on_append,
            self.publish,
            data.feed,
            message.message,
            context=message.context,
            from_=message.from_,
            to=message.to,
            in_reply_to=message.in_reply_to,
            event_id=event.event_id,
        )
