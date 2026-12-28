"""Channels, clocks and monitors declared in Python, with periodic checks and
upstream MCP push streams."""

from __future__ import annotations

import asyncio
import inspect
import math
from abc import ABC, abstractmethod
from collections.abc import Callable, Coroutine, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal

from fastmcp import Client
from fastmcp_events import EventOccurrence
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    TypeAdapter,
    ValidationError,
)

from .messages import Message
from .models import Context, Topic
from .runtime import commit

if TYPE_CHECKING:
    from .server import Croncierge, Details
    from .storage import History, StoredEvent


class MonitorError(ValueError):
    """A failed check whose message every client of the server may read."""


def failure(error: BaseException) -> str:
    """Upstream diagnostics can contain secrets. Only show a MonitorError's message."""
    if isinstance(error, ValidationError):
        # Pydantic wraps the errors that a settings model raises.
        causes = [item.get("ctx", {}).get("error") for item in error.errors()]
        error = next((e for e in causes if isinstance(e, MonitorError)), error)
    return str(error)[:500] if isinstance(error, MonitorError) else type(error).__name__


class Check(BaseModel):
    """Progress of a polling producer during its current run."""

    status: Literal["pending", "ok", "retrying"] = "pending"
    last_success_at: AwareDatetime | None = None
    error: str | None = Field(default=None, exclude_if=lambda v: v is None)
    job: str | None = Field(default=None, exclude_if=lambda v: v is None)
    trigger: str | None = Field(default=None, exclude_if=lambda v: v is None)
    location: Literal["starting", "ready", "retrying", "idle"] | None = Field(
        default=None, exclude_if=lambda v: v is None
    )


class SourceUpdate(BaseModel):
    """What changed in a public source. Treat upstream text as untrusted data."""

    model_config = ConfigDict(extra="forbid")

    # This is the upstream ID. An event also has the name it was given here.
    source: str = Field(
        min_length=1, max_length=205, pattern=r"^[a-zA-Z0-9_][a-zA-Z0-9._/-]*$"
    )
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
    """One successful poll. Keys are stable identifiers in the upstream source.

    Set done to turn the monitor off for good once these events are recorded.
    """

    cursor: str
    events: Mapping[str, BaseModel | NamedEvent] = field(default_factory=dict)
    done: bool = False


Poll = Callable[[str | None], Coroutine[Any, Any, Batch | None]]


class Handle:
    """One channel, clock or monitor, declared in Python or looked up by name."""

    if TYPE_CHECKING:
        _owner: Croncierge
        _feed_name: str
        _feed_id: str | None

    def _bind(self, server: Croncierge, name: str, identity: str | None = None) -> None:
        # Outside the dataclass and Pydantic fields: never serialize a server
        # into a declaration, a cursor or an MCP result.
        object.__setattr__(self, "_owner", server)
        object.__setattr__(self, "_feed_name", name)
        object.__setattr__(self, "_feed_id", identity)

    @property
    def _server(self) -> Croncierge:
        server = getattr(self, "_owner", None)
        if server is None:
            raise RuntimeError("Add this to a Croncierge server first.")
        return server

    async def get(self) -> Details:
        server = self._server
        saved = await asyncio.to_thread(
            server._broker.store.get, self._feed_name, expected_id=self._feed_id
        )
        return await server._describe(saved, datetime.now(UTC))

    async def update(
        self,
        *,
        config: dict[str, Any] | None = None,
        paused: bool | None = None,
        snooze_until: str | None = None,
        retention: str | None = None,
        stop_n: int | None = None,
        stop_at: str | None = None,
    ) -> Details:
        server = self._server
        broker = server._broker
        old = await asyncio.to_thread(
            broker.store.get, self._feed_name, expected_id=self._feed_id
        )
        if old.type in broker.plugins and (config or stop_n or stop_at):
            raise ValueError("Only paused and retention can change here.")
        if retention and broker.plugin_name(old) in broker.log.unsaved:
            raise ValueError("Only a channel or a plugin of yours has a retention.")
        now = datetime.now(UTC)
        updated = old.update(
            models=broker.models,
            config=config,
            paused=paused,
            snooze_until=snooze_until,
            retention=retention,
            stop_n=stop_n,
            stop_at=stop_at,
            now=now,
        )
        result = await server._describe(updated, now)
        await commit(
            lambda: server._changed(updated.type), broker.store.replace, old, updated
        )
        return result

    async def pause(self) -> Details:
        return await self.update(paused=True)

    async def resume(self) -> Details:
        return await self.update(paused=False)

    async def snooze(self, until: str) -> Details:
        return await self.update(snooze_until=until)

    async def publish(
        self,
        message: str,
        context: Context | None = None,
        *,
        from_: str | None = None,
        to: list[str] | None = None,
        in_reply_to: str | None = None,
    ) -> StoredEvent:
        broker = self._server._broker
        return await commit(
            broker.published,
            broker.publish,
            self._feed_name,
            message,
            context=context,
            from_=from_,
            to=to,
            in_reply_to=in_reply_to,
            expected_id=self._feed_id,
        )

    async def list_events(self, limit: int = 50, after: str | None = None) -> History:
        broker = self._server._broker
        saved = await asyncio.to_thread(
            broker.store.get, self._feed_name, expected_id=self._feed_id
        )
        plugin = broker.plugin_name(saved)
        if plugin in broker.log.unsaved:
            await broker.deliver()
            # Clocks and monitors put their ID in each event's. Other plugins can't.
            keeps = broker.plugins[plugin]._keeps_records
            return await broker.log.history(
                plugin,
                saved.id,
                named=saved.name if keeps else None,
                limit=limit,
                after=after,
            )
        return await asyncio.to_thread(
            broker.store.history,
            self._feed_name,
            now=datetime.now(UTC),
            limit=limit,
            after=after,
            expected_id=self._feed_id,
        )

    async def delete_event(self, event_id: str) -> bool:
        return await asyncio.to_thread(
            self._server._broker.delete_event,
            self._feed_name,
            event_id,
            expected_id=self._feed_id,
        )

    async def delete(self) -> bool:
        server = self._server
        broker = server._broker
        if (
            self._feed_name in broker.installed
            and (
                await asyncio.to_thread(
                    broker.store.get, self._feed_name, expected_id=self._feed_id
                )
            ).type
            == "installed"
        ):
            raise ValueError(
                "Pause this monitor, or remove it from the server's Python code."
            )
        return await commit(
            server._changed,
            server._broker.delete,
            self._feed_name,
            expected_id=self._feed_id,
        )


@dataclass(frozen=True)
class _Source(Handle, ABC):
    """A producer controls its logical event names and payload schemas."""

    name: str
    events: Mapping[str, type[BaseModel]] | None = field(default=None, kw_only=True)

    def __post_init__(self) -> None:
        TypeAdapter(Topic).validate_python(self.name)
        # Validate the effective declaration, including subclass event_models.
        models = self.event_models
        if not models:
            raise ValueError("Declare at least one event.")
        for name, model in models.items():
            TypeAdapter(Topic).validate_python(name)
            if not inspect.isclass(model) or not issubclass(model, BaseModel):
                raise TypeError("Each event needs a Pydantic model.")
        if self.events is not None:
            object.__setattr__(self, "events", MappingProxyType(dict(self.events)))

    @property
    def event_models(self) -> Mapping[str, type[BaseModel]]:
        return self.events if self.events is not None else {self.name: Message}

    @property
    def source_id(self) -> str:
        return self.name

    def named_event(self, item: BaseModel | NamedEvent) -> NamedEvent:
        """With one event type, poll can return their payload directly."""
        models = self.event_models
        if isinstance(item, NamedEvent):
            event = item
        elif len(models) == 1:
            event = NamedEvent(next(iter(models)), item)
        else:
            raise ValueError(f"Monitor {self.name} must return a NamedEvent.")
        if models.get(event.name) is not type(event.payload):
            raise ValueError(f"Invalid event in monitor {self.name}.")
        if (
            isinstance(event.payload, SourceUpdate)
            and event.payload.source != self.source_id
        ):
            raise ValueError(f"Invalid source for monitor {self.name}.")
        return event


@dataclass(frozen=True)
class Channel(Handle):
    """A channel of the message board, for a server that opens one in Python."""

    name: str
    retention: str | None = field(default=None, kw_only=True)

    def __post_init__(self) -> None:
        TypeAdapter(Topic).validate_python(self.name)


@dataclass(frozen=True)
class Monitor(_Source):
    """Check something on a schedule. Implement poll to say what's new."""

    every: float = 60
    model: type[BaseModel] = Message
    # The most seconds one check can take in a Dagster worker.
    timeout: float = field(default=40, kw_only=True)

    def __post_init__(self) -> None:
        super().__post_init__()
        if (
            isinstance(self.every, bool)
            or not math.isfinite(self.every)
            or self.every <= 0
        ):
            raise ValueError("A monitor's interval must be positive and finite.")
        if not math.isfinite(self.timeout) or self.timeout <= 0:
            raise ValueError("A monitor's timeout must be positive and finite.")
        if self.events is not None and self.model is not Message:
            raise ValueError("Declare events or a single model, not both.")
        if not inspect.iscoroutinefunction(self.poll):
            raise TypeError("A monitor needs an async poll function.")

    @property
    def event_models(self) -> Mapping[str, type[BaseModel]]:
        return self.events if self.events is not None else {self.name: self.model}

    @abstractmethod
    async def poll(self, cursor: str | None) -> Batch | None:
        """Return new items with the next cursor, or None when unchanged."""

    async def _next_batch(
        self, cursor: str | None, *, check: Check | None = None
    ) -> Batch | None:
        return await self.read(cursor)

    async def read(self, cursor: str | None) -> Batch | None:
        """Read one validated batch for the server or an external runner."""
        batch = await self.poll(cursor)
        if batch is None or (batch.cursor == cursor and not batch.done):
            return None
        if not isinstance(batch.cursor, str) or not batch.cursor:
            raise ValueError("Provide a nonempty string cursor for a new batch.")
        # Validate the whole batch before emitting even the first item. A monitor
        # can only publish its declared type, never another source's events.
        for key, data in batch.events.items():
            if not isinstance(key, str) or not key:
                raise ValueError(f"Invalid event in monitor {self.name}.")
            self.named_event(data)
        return batch


@dataclass(frozen=True)
class _FunctionMonitor(Monitor):
    function: Poll = field(kw_only=True)

    async def poll(self, cursor: str | None) -> Batch | None:
        return await self.function(cursor)


def monitor(
    name: str,
    *,
    every: float,
    model: type[BaseModel] = Message,
    events: Mapping[str, type[BaseModel]] | None = None,
) -> Callable[[Poll], Monitor]:
    """Check an upstream source every N seconds. Return None if unchanged."""

    def register(poll: Poll) -> Monitor:
        if not inspect.iscoroutinefunction(poll):
            raise TypeError("A monitor needs an async poll function.")
        return _FunctionMonitor(
            name=name,
            every=every,
            function=poll,
            model=model,
            events=events,
        )

    return register


@dataclass(frozen=True)
class Clock(_Source):
    """A one-shot or recurring clock."""

    when: str
    timezone: str | None = None
    start: str | None = None
    stop_at: str | None = None
    note: str = ""
    context: Context = field(default_factory=dict)
    # The earlier name of stop_at.
    until: str | None = field(default=None, kw_only=True)

    def __post_init__(self) -> None:
        super().__post_init__()
        if self.until is not None:
            if self.stop_at is not None:
                raise ValueError("Supply stop_at only. until is its old name.")
            object.__setattr__(self, "stop_at", self.until)


_FORWARDED = "io.croncierge/forwarded"


@dataclass(frozen=True)
class MCPMonitor(_Source):
    """Project one upstream MCP push subscription onto a local monitor."""

    client: Callable[[], Client] = field(repr=False)
    event: str
    arguments: dict[str, Any] | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        super().__post_init__()
        if not self.event.strip():
            raise ValueError("An MCP monitor needs an upstream event name.")
        if inspect.iscoroutinefunction(self.transform) or inspect.isasyncgenfunction(
            self.transform
        ):
            raise TypeError("MCPMonitor.transform must be synchronous.")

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
            raise ProjectionError(f"Invalid event in monitor {self.name}.") from None


class ProjectionError(ValueError):
    """Sanitized error safe for operator logs."""
