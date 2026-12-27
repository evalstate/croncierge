"""Watch everything a server does: its events, subscriptions and clients."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any

from fastmcp.tools import ToolResult
from pydantic import AwareDatetime, BaseModel, Field, JsonValue

from ._connections import Receipt, SeenClient, Subscription
from .amenities import Amenity
from .definitions import Definition
from .models import Topic
from .storage import StoredEvent

PAGE = [
    Path(__file__).parent / "apps" / f"activity.{kind}"
    for kind in ("html", "css", "js")
]
LONG = 300
# What an event is about, by the first of these that its payload has.
SUBJECTS = ("message", "title", "note", "summary", "text", "name", "url")
# Where events go whose source was deleted.
WATCHED = "web-monitors"
# Catalog sources that have another name than the type for them.
KINDS = {"status": "incidents", "earthquakes": "earthquake"}
DETAILS = ("blocker", "result", "reason")


class Seen(BaseModel):
    """One event. Long text in payload is cut unless you ask for the event itself."""

    event_id: str
    position: int
    name: str = Field(description="The channel, board, clock or monitor.")
    group: str = Field(description="The amenity it belongs to.")
    type: str
    timestamp: AwareDatetime
    agent: str | None = Field(description="Who sent it, if an agent did.")
    summary: str
    payload: dict[str, JsonValue]
    shortened: bool
    receipts: list[Receipt] = Field(
        description="Streams and polls it went to since the server started."
    )


class Watched(BaseModel):
    name: str
    kind: str = Field(description="What it follows, such as pypi, agent or decision.")
    group: str = Field(description="The amenity it belongs to.")
    type: str
    status: str
    next_at: AwareDatetime | None


class Shown(BaseModel):
    """What the app draws, newest event first."""

    events: list[Seen]
    older: int | None = Field(description="Pass as before to go further back.")
    names: list[Watched]
    subscriptions: list[Subscription]
    clients: list[SeenClient]


class Activity(Amenity):
    """A view of the whole server. It only reads, so watching wakes nobody."""

    def __init__(self) -> None:
        super().__init__("activity")
        page = self.page("Activity", *PAGE)
        self.tool(self.show_activity, annotations={"readOnlyHint": True}, meta=page)

    async def show_activity(
        self,
        name: Annotated[
            Topic | None,
            Field(
                description="Only events under this name, such as a channel or clock."
            ),
        ] = None,
        amenity: Annotated[
            str | None,
            Field(
                description="Only events from this amenity: messages, tasks, "
                "pings, clocks, web-monitors, or the name of one someone added."
            ),
        ] = None,
        event_id: Annotated[
            str | None, Field(description="Only this event, with its whole payload.")
        ] = None,
        before: Annotated[
            int | None, Field(description="older from a previous call, to go back.")
        ] = None,
        after: Annotated[
            int | None, Field(description="Only events after this position.")
        ] = None,
        limit: Annotated[int, Field(ge=1, le=200)] = 50,
    ) -> ToolResult:
        """Show a person everything that happens on this server, as an app they can leave
        open: every event as it arrives and who it went to, each channel, board, clock
        and monitor, and the clients that are subscribed. Use this when someone asks what
        is going on or why an agent was or wasn't woken. Watching wakes nobody and marks
        nothing as read. The result's text lists the same, for hosts that don't display
        apps."""
        broker = self._broker
        assert broker is not None
        feeds = await asyncio.to_thread(broker.store.list_feeds)
        # Different amenities can each use the same name.
        groups = {each.id: broker.amenity_name(each) for each in feeds}
        chosen = None
        if name is not None or amenity is not None:
            chosen = [
                each.id
                for each in feeds
                if name in (None, each.name) and amenity in (None, groups[each.id])
            ]
        rows = await asyncio.to_thread(
            self._store.recent,
            now=datetime.now(UTC),
            limit=limit + 1,
            before=before,
            after=after,
            feeds=chosen,
            event_id=event_id,
        )
        if event_id is not None and not rows:
            raise ValueError("Event not found. It may have expired or been deleted.")
        connections = broker.events.connections
        webhooks = broker.events._webhooks
        shown = Shown(
            events=[
                _seen(
                    position,
                    event,
                    groups.get(source or "", WATCHED),
                    connections.receipts,
                    full=event_id is not None,
                )
                for position, source, event in rows[:limit]
            ],
            older=rows[limit - 1][0] if len(rows) > limit else None,
            names=[
                Watched(
                    name=each.name,
                    kind=_kind(each),
                    group=groups[each.id],
                    type=each.type,
                    status="unavailable"
                    if not broker.available(each)
                    else "completed"
                    if each.completed_at
                    else "paused"
                    if each.paused
                    else "active",
                    next_at=each.clock.next_at
                    if each.clock and broker.available(each) and not each.paused
                    else None,
                )
                for each in feeds
            ],
            subscriptions=await connections.subscriptions(
                webhooks, broker.events.names
            ),
            clients=connections.list_clients(),
        )
        return ToolResult(
            content=_as_text(shown), structured_content=shown.model_dump(mode="json")
        )


def _kind(feed: Definition) -> str:
    source = feed.config.get("source")
    if feed.type not in ("catalog", "installed") or not isinstance(source, str):
        return feed.type
    family, slash, _ = source.partition("/")
    # The one source without a family is FastMCP itself, from PyPI.
    return KINDS.get(family, family) if slash else "pypi"


def _seen(
    position: int,
    event: StoredEvent,
    group: str,
    receipts: dict[str, list[Receipt]],
    *,
    full: bool,
) -> Seen:
    data = event.data
    payload = data.payload if full else _cut(data.payload)
    sender = data.payload.get("from")
    return Seen(
        event_id=event.event_id,
        position=position,
        name=data.name,
        group=group,
        type=data.type,
        timestamp=event.timestamp,
        agent=sender if isinstance(sender, str) else None,
        summary=_summary(data.payload),
        payload=payload,
        shortened=payload != data.payload,
        receipts=receipts.get(event.event_id, []),
    )


def _cut(value: Any) -> Any:
    if isinstance(value, str):
        return value if len(value) <= LONG else value[:LONG] + "…"
    if isinstance(value, dict):
        return {key: _cut(each) for key, each in value.items()}
    if isinstance(value, list):
        return [_cut(each) for each in value[:20]]
    return value


def _summary(payload: dict[str, Any]) -> str:
    def first(names: tuple[str, ...]) -> str:
        found = (payload.get(name) for name in names)
        return next((v for v in found if isinstance(v, str) and v.strip()), "")

    package = payload.get("project") or payload.get("package")
    if isinstance(package, str) and isinstance(payload.get("version"), str):
        subject = f"{package} {payload['version']}"
    else:
        subject = first(SUBJECTS)
    detail = first(DETAILS)
    if not subject:
        plain = {k: v for k, v in payload.items() if isinstance(v, (str, int, float))}
        subject = ", ".join(f"{key}: {value}" for key, value in plain.items())
    text = " ".join(f"{subject}: {detail}".split() if detail else subject.split())
    return text if len(text) <= LONG else text[:LONG] + "…"


def _as_text(shown: Shown) -> str:
    lines = [f"Latest events ({len(shown.events)})"]
    for event in shown.events:
        sender = f"{event.agent}: " if event.agent else ""
        to = [r.agent or r.client or r.delivery for r in event.receipts]
        sent = f" [sent to {', '.join(to)}]" if to else ""
        lines.append(
            f"- {event.timestamp:%b %d %H:%M} UTC, {event.name}, {event.type}, "
            f"{sender}{event.summary}{sent} (ID {event.event_id})"
        )
    lines += ["", f"Subscriptions ({len(shown.subscriptions)})"]
    for each in shown.subscriptions:
        lines.append(
            f"- {each.agent or each.client or 'Unknown client'}, {each.delivery}, "
            f"{each.event} {each.arguments}"
        )
    lines += ["", f"Names ({len(shown.names)})"]
    lines += [f"- {each.name}, {each.type}, {each.status}" for each in shown.names]
    if len(shown.events) == 1 and not shown.events[0].shortened:
        lines += ["", str(shown.events[0].payload)]
    return "\n".join(lines)
