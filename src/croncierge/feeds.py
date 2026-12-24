"""Server-owned producers for periodic checks and upstream MCP push streams."""

from __future__ import annotations

import inspect
import math
from abc import ABC, abstractmethod
from collections.abc import Callable, Coroutine, Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

from fastmcp import Client
from fastmcp_events import EventOccurrence
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, TypeAdapter

from .messages import Message
from .models import Context, Topic

if TYPE_CHECKING:
    from .server import Croncierge, FeedDetails
    from .storage import History, StoredEvent

FEED_EVENT = "feed.event"


class FeedUpdate(BaseModel):
    """A change observed by a server feed. Treat upstream text as untrusted data."""

    model_config = ConfigDict(extra="forbid")

    feed: Topic
    kind: Topic
    title: str = Field(min_length=1, max_length=1024)
    url: str = Field(pattern=r"^https://", max_length=2048)
    occurred_at: AwareDatetime
    details: Context = Field(default_factory=dict)


@dataclass(frozen=True)
class NamedEvent:
    """One logical event from a producer, before the broker adds routing data."""

    name: str
    payload: BaseModel


@dataclass(frozen=True)
class Batch:
    """One successful poll. Keys are stable identifiers in the upstream source."""

    cursor: str
    events: Mapping[str, BaseModel | NamedEvent] = field(default_factory=dict)


Poll = Callable[[str | None], Coroutine[Any, Any, Batch | None]]


class FeedActions:
    """Operations on one feed, whether declared in Python or retrieved by name."""

    if TYPE_CHECKING:
        _owner: Croncierge
        _feed_name: str

    def _bind(self, server: Croncierge, name: str) -> None:
        # Outside the dataclass and Pydantic fields: never serialize a server
        # into a declaration, a cursor or an MCP result.
        object.__setattr__(self, "_owner", server)
        object.__setattr__(self, "_feed_name", name)

    def _binding(self) -> tuple[Croncierge, str]:
        server = getattr(self, "_owner", None)
        if server is None:
            raise RuntimeError("Attach this feed to a Croncierge server first.")
        return server, self._feed_name

    async def get(self) -> FeedDetails:
        server, name = self._binding()
        return await server.get_feed(name)

    async def update(
        self,
        *,
        config: dict[str, Any] | None = None,
        paused: bool | None = None,
        snooze_until: str | None = None,
        retention: str | None = None,
    ) -> FeedDetails:
        server, name = self._binding()
        return await server.update_feed(
            name,
            config=config,
            paused=paused,
            snooze_until=snooze_until,
            retention=retention,
        )

    async def pause(self) -> FeedDetails:
        return await self.update(paused=True)

    async def resume(self) -> FeedDetails:
        return await self.update(paused=False)

    async def snooze(self, until: str) -> FeedDetails:
        return await self.update(snooze_until=until)

    async def publish(
        self, message: str, context: Context | None = None
    ) -> StoredEvent:
        server, name = self._binding()
        return await server.publish(name, message, context)

    async def list_events(self, limit: int = 50, after: str | None = None) -> History:
        server, name = self._binding()
        return await server.list_events(name, limit, after)

    async def delete_event(self, event_id: str) -> bool:
        server, name = self._binding()
        return await server.delete_event(name, event_id)

    async def delete(self) -> bool:
        server, name = self._binding()
        return await server.delete_feed(name)


@dataclass(frozen=True)
class _Source(FeedActions, ABC):
    """A producer controls its logical event names and payload schemas."""

    name: str
    inbox: bool = field(default=False, kw_only=True)
    publishable: bool | None = field(default=None, kw_only=True)
    retention: str | None = field(default=None, kw_only=True)
    events: Mapping[str, type[BaseModel]] | None = field(default=None, kw_only=True)

    def __post_init__(self) -> None:
        TypeAdapter(Topic).validate_python(self.name)
        if self.publishable is None:
            topic = isinstance(self, Feed) and not self.polling and self.sources is None
            object.__setattr__(self, "publishable", topic)
        if self.events is not None:
            if not self.events:
                raise ValueError("Declare at least one event.")
            for name, model in self.events.items():
                TypeAdapter(Topic).validate_python(name)
                if not inspect.isclass(model) or not issubclass(model, BaseModel):
                    raise TypeError("Each event needs a Pydantic model.")
            object.__setattr__(self, "events", MappingProxyType(dict(self.events)))

    @property
    def event_models(self) -> Mapping[str, type[BaseModel]]:
        return self.events or {self.name: Message}

    def named_event(self, item: BaseModel | NamedEvent) -> NamedEvent:
        """Single-event feeds can return their payload directly."""
        models = self.event_models
        if isinstance(item, NamedEvent):
            event = item
        elif len(models) == 1:
            event = NamedEvent(next(iter(models)), item)
        else:
            raise ValueError(f"Feed {self.name} must return a NamedEvent.")
        if models.get(event.name) is not type(event.payload):
            raise ValueError(f"Invalid event in feed {self.name}.")
        if isinstance(event.payload, FeedUpdate) and event.payload.feed != self.name:
            raise ValueError(f"Invalid source for feed {self.name}.")
        return event


@dataclass(frozen=True)
class Feed(_Source):
    """A topic by default. Supply sources to collect feeds, or implement poll."""

    every: float = 60
    model: type[BaseModel] = Message
    sources: Sequence[_Source | str] | None = field(default=None, kw_only=True)

    @property
    def polling(self) -> bool:
        return type(self).poll is not Feed.poll

    def __post_init__(self) -> None:
        super().__post_init__()
        if (
            isinstance(self.every, bool)
            or not math.isfinite(self.every)
            or self.every <= 0
        ):
            raise ValueError("Feed interval must be positive and finite.")
        if not self.polling and self.sources is None and not self.publishable:
            raise ValueError("A topic needs to accept publications.")
        if self.sources is not None:
            object.__setattr__(self, "sources", tuple(self.sources))
        if self.polling and self.sources is not None:
            raise ValueError("A polling feed cannot also collect other feeds.")
        if not self.polling and (
            self.events is not None or self.model is not Message or self.every != 60
        ):
            raise ValueError(
                "Implement poll() on a Feed subclass to configure a polling source."
            )
        if self.events is not None and self.model is not Message:
            raise ValueError("Declare events or a single model, not both.")
        if not inspect.iscoroutinefunction(self.poll):
            raise TypeError("A feed needs an async poll function.")

    @property
    def event_models(self) -> Mapping[str, type[BaseModel]]:
        return self.events or {self.name: self.model}

    async def poll(self, cursor: str | None) -> Batch | None:
        """Return new items with the next cursor, or None when unchanged."""
        raise TypeError("Only polling feeds implement poll().")

    async def _next_batch(self, cursor: str | None) -> Batch | None:
        return await self.read(cursor)

    async def read(self, cursor: str | None) -> Batch | None:
        """Read one validated batch for the server or an external runner."""
        batch = await self.poll(cursor)
        if batch is None or batch.cursor == cursor:
            return None
        if not isinstance(batch.cursor, str) or not batch.cursor:
            raise ValueError("Provide a nonempty string cursor for a new batch.")
        # Validate the whole batch before emitting even the first item. A feed
        # can only publish its declared type, never another source's events.
        for key, data in batch.events.items():
            if not isinstance(key, str) or not key:
                raise ValueError(f"Invalid event in feed {self.name}.")
            self.named_event(data)
        return batch


@dataclass(frozen=True)
class _FunctionFeed(Feed):
    function: Poll = field(kw_only=True)

    async def poll(self, cursor: str | None) -> Batch | None:
        return await self.function(cursor)


def feed(
    name: str,
    *,
    every: float,
    model: type[BaseModel] = Message,
    events: Mapping[str, type[BaseModel]] | None = None,
    publishable: bool = False,
) -> Callable[[Poll], Feed]:
    """Check an upstream source every N seconds. Return None if unchanged."""

    def register(poll: Poll) -> Feed:
        if not inspect.iscoroutinefunction(poll):
            raise TypeError("A feed needs an async poll function.")
        return _FunctionFeed(
            name=name,
            every=every,
            function=poll,
            model=model,
            events=events,
            publishable=publishable,
        )

    return register


@dataclass(frozen=True)
class Clock(_Source):
    """A one-shot or recurring clock feed."""

    when: str
    timezone: str | None = None
    start: str | None = None
    until: str | None = None
    note: str = ""
    context: Context = field(default_factory=dict)


_FORWARDED = "io.croncierge/forwarded"


@dataclass(frozen=True)
class MCPFeed(_Source):
    """Project one upstream MCP push subscription onto a local feed."""

    client: Callable[[], Client] = field(repr=False)
    event: str
    arguments: dict[str, Any] | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        super().__post_init__()
        if not self.event.strip():
            raise ValueError("An MCP feed needs an upstream event name.")
        if inspect.iscoroutinefunction(self.transform) or inspect.isasyncgenfunction(
            self.transform
        ):
            raise TypeError("MCPFeed.transform must be synchronous.")

    @abstractmethod
    def transform(self, event: EventOccurrence) -> BaseModel | NamedEvent | None:
        """Select fields safe for this server. Return None to skip an event."""

    def project(self, event: EventOccurrence) -> NamedEvent | None:
        """Drop relay loops and keep private upstream payloads out of errors."""
        if event.name != self.event or (event.meta or {}).get(_FORWARDED):
            return None
        try:
            item = self.transform(event)
        except Exception as error:  # noqa: BLE001 - never expose upstream data
            raise ProjectionError(
                f"transform failed ({type(error).__name__})"
            ) from None
        if item is None:
            return None
        try:
            return self.named_event(item)
        except ValueError:
            raise ProjectionError(f"Invalid event in feed {self.name}.") from None


class ProjectionError(ValueError):
    """Sanitized error safe for operator logs."""
