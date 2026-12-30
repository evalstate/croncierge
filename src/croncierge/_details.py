"""What the server says about each channel, clock, and monitor."""

from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING, Annotated, Any, Literal

from pydantic import AwareDatetime, BaseModel, Field, JsonValue

from ._registrations import Registration
from .definitions import CODE_MONITORS, Definition, Producer
from .events import event_schema
from .monitors import Check, Handle, Monitor

if TYPE_CHECKING:
    from .broker import Broker

# What agents and --enable call a type that is saved under another name.
_TYPES = {kind: name for name, kind in CODE_MONITORS.items()}
Status = Literal["active", "paused", "completed", "unavailable"]
Limit = Annotated[int, Field(ge=1, le=100)]
Offset = Annotated[int, Field(ge=0)]


class Summary(BaseModel):
    name: str
    type: str
    status: Status
    retention: str | None = Field(
        default=None,
        exclude_if=lambda value: value is None,
        description="How long new events are kept, if this keeps them.",
    )
    next_at: AwareDatetime | None


class Details(Summary, Handle):
    config: dict[str, JsonValue]
    now: AwareDatetime
    upcoming: list[AwareDatetime]
    completed_at: AwareDatetime | None
    stop_n: int | None = Field(default=None, exclude_if=lambda value: value is None)
    stop_at: AwareDatetime | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    events: dict[str, dict[str, Any]]
    subscription: dict[str, Any] | None = Field(
        description="Subscribe with this to be woken. Null if that plugin is off."
    )
    preview: bool
    check: Check | None = Field(default=None, exclude_if=lambda value: value is None)
    error: str | None = Field(
        default=None,
        exclude_if=lambda value: value is None,
        description="Why the server can't load this.",
    )


def summarize(broker: Broker, feed: Definition) -> Summary:
    available = broker.available(feed)
    status: Status = "active"
    if not available:
        status = "unavailable"
    elif feed.completed_at:
        status = "completed"
    elif feed.paused:
        status = "paused"
    return Summary(
        name=feed.name,
        type=_TYPES.get(feed.type, feed.type),
        status=status,
        retention=None
        if broker.plugin_name(feed) in broker.log.unsaved
        else feed.retention,
        next_at=feed.clock.next_at
        if feed.clock and available and not feed.paused
        else None,
    )


def _schemas(
    broker: Broker, feed: Definition, producer: Producer | None
) -> dict[str, dict[str, Any]]:
    if plugin := broker.plugins.get(feed.type):
        return {
            kind: model.model_json_schema(mode="serialization")
            for kind, model in plugin.events.items()
        }
    if not broker.available(feed):
        return {}
    return event_schema(feed, producer)


def describe(
    broker: Broker, feed: Definition, now: datetime, *, preview: bool = False
) -> Details:
    producer = broker.producer(feed) if broker.available(feed) else None
    check = broker.checks.get((feed.id, feed.revision))
    if broker.polls and not preview and isinstance(producer, Monitor):
        check = broker.polls.poll_status(feed) or check
        runtime = broker.embedded or broker.deployment
        if runtime and not feed.paused and not feed.completed_at:
            registration = Registration.of(feed, producer.every)
            registered = broker.registrations.get(feed.id) == registration
            check = (check or Check()).model_copy(
                update={
                    "job": registration.job,
                    "trigger": registration.trigger,
                    "location": runtime.status if registered else "starting",
                }
            )
    events = _schemas(broker, feed, producer)
    plugin = broker.plugins.get(broker.plugin_name(feed))
    return Details(
        **summarize(broker, feed).model_dump(),
        config=feed.config,
        now=now,
        completed_at=feed.completed_at,
        stop_n=feed.stop_n,
        stop_at=feed.stop_at,
        upcoming=feed.clock.preview() if feed.clock and broker.available(feed) else [],
        events=events,
        preview=preview,
        check=check.model_copy() if check else None,
        error=broker.load_error(feed),
        subscription=plugin.subscription(feed.name) if plugin else None,
    )
