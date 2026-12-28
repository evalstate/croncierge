"""Bridge FastMCP's event log API to the transactions that commit broker events."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

from fastmcp_events.extension import Event
from fastmcp_events.log import EventLog, InMemoryEventLog, LogRead

from .events import CLOCK_FIRED
from .messages import MESSAGE_EVENT
from .storage import History, Store, StoredEvent

# Saved groups whose name differs from their plugin's.
GROUPS = {"channel": "messages", "clock": "clocks", "feed": "web-monitors"}
_TYPES = {MESSAGE_EVENT: "messages", CLOCK_FIRED: "clocks"}


def _belongs(data: dict[str, Any]) -> str:
    """The plugin that an event is from. A custom store may leave out its group."""
    group = data.get("group") or _TYPES.get(data["type"], "feed")
    return GROUPS.get(group, group)


class BrokerLog(EventLog):
    """One shared log for every plugin's events. A write wakes all connected streams."""

    def __init__(
        self, store: Store, deliver: Callable[[], Awaitable[None]] | None = None
    ):
        self.store = store
        # Brings in what is saved but not yet handed over, so that a client that polls
        # right after a change finds its events.
        self._deliver = deliver
        self._changed = asyncio.Event()
        # Plugins that save no events. FastMCP decides how long to hold theirs.
        self.unsaved: set[str] = set()
        self._memory = InMemoryEventLog()

    def notify(self) -> None:
        """Call on the server event loop after a successful write transaction."""
        changed, self._changed = self._changed, asyncio.Event()
        changed.set()

    async def head(self, name: str) -> str:
        if name in self.unsaved:
            return await self._memory.head(name)
        return await asyncio.to_thread(self.store.head)

    async def read(self, name: str, cursor: str, *, count: int) -> LogRead:
        if name in self.unsaved:
            if self._deliver:
                await self._deliver()
            return await self._memory.read(name, cursor, count=count)
        page = await asyncio.to_thread(
            self.store.read, cursor, count=count, now=datetime.now(UTC)
        )
        entries = [
            (after, replace(event, data=_without_group(event.data)))
            for after, event in page.entries
            if _belongs(event.data) == name
        ]
        return replace(page, entries=entries)

    async def wait(self, name: str, cursor: str | None, timeout: float) -> bool:
        if name in self.unsaved:
            return await self._memory.wait(name, cursor, timeout)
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

    async def held(self, name: str, after: str = "") -> list[tuple[str, StoredEvent]]:
        """What FastMCP still holds for a plugin that saves nothing, oldest first, each
        with the cursor that follows it."""
        found, more = [], True
        while more:
            page = await self._memory.read(name, after, count=1000)
            after, more = page.cursor, page.more
            found += [
                (
                    cursor,
                    StoredEvent.model_validate(
                        {
                            "event_id": event.event_id,
                            "timestamp": event.timestamp,
                            "data": event.data,
                        }
                    ),
                )
                for cursor, event in page.entries
            ]
        return found

    async def history(
        self,
        name: str,
        identity: str,
        *,
        named: str | None = None,
        limit: int,
        after: str | None,
    ) -> History:
        """The events that FastMCP holds from one clock or monitor, by its ID, or that a
        plugin emitted under a name."""
        if not 1 <= limit <= 100:
            raise ValueError("Use a page size between 1 and 100.")
        source, _, cursor = (after or f"{identity}:").rpartition(":")
        if source != identity:
            raise ValueError("Use a cursor that list_events returned for this name.")
        found = [
            (position, event)
            for position, event in await self.held(name, cursor)
            if (
                event.event_id.startswith(f"{identity}:")
                if named is None
                else event.data.name == named
            )
        ]
        return History(
            events=[event for _, event in found[:limit]],
            next_cursor=f"{identity}:{found[limit - 1][0]}"
            if len(found) > limit
            else None,
        )

    async def append(self, name: str, event: Event) -> None:
        if name not in self.unsaved:
            raise ValueError("Send events from a plugin's transaction.")
        await self._memory.append(name, event)


def _without_group(data: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in data.items() if key != "group"}
