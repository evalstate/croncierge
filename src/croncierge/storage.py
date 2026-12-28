"""What the broker reads from its database."""

from __future__ import annotations

from dataclasses import dataclass

from pydantic import AwareDatetime, BaseModel

from .events import Event


class StoredEvent(BaseModel):
    event_id: str
    timestamp: AwareDatetime
    data: Event


@dataclass(frozen=True)
class Outgoing:
    """An event from a clock or a monitor, on its way to FastMCP."""

    plugin: str
    event: StoredEvent
    forwarded: bool = False


class History(BaseModel):
    events: list[StoredEvent]
    next_cursor: str | None
