"""The broker's storage contract. Each method owns its whole transaction."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from datetime import datetime
from typing import Protocol

from fastmcp_events.log import LogRead
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from .definitions import Definition
from .events import FeedEvent
from .models import Context


class StoredEvent(BaseModel):
    event_id: str
    timestamp: AwareDatetime
    data: FeedEvent


class History(BaseModel):
    events: list[StoredEvent]
    next_cursor: str | None


class Post(BaseModel):
    """One message on the board. Pass message_id to reply to answer it."""

    model_config = ConfigDict(
        validate_by_name=True, validate_by_alias=True, serialize_by_alias=True
    )

    message_id: str
    from_: str | None = Field(alias="from")
    to: list[str] | None = Field(
        description="Who it is for. Null means everyone who follows the channel."
    )
    in_reply_to: str | None
    posted_at: AwareDatetime
    message: str
    context: Context | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    shortened: bool = Field(
        default=False,
        exclude_if=lambda value: not value,
        description="Text was cut or context left out. read_thread has all of it.",
    )


class Thread(BaseModel):
    """A message with the replies under it. message is null if it was deleted."""

    thread: str
    channel: str
    message: Post | None
    reply_count: int
    latest_replies: list[Post]
    last_activity: AwareDatetime


class ThreadPage(BaseModel):
    """A thread in full, oldest message first."""

    thread: str
    channel: str
    messages: list[Post]
    next_cursor: str | None


class ChannelPage(BaseModel):
    """Threads with the latest activity first. Pass newest as since to see what changed
    after this page, or older as before to go further back."""

    threads: list[Thread]
    newest: str
    older: str | None


class ChannelSummary(BaseModel):
    channel: str
    thread_count: int
    message_count: int
    last_activity: AwareDatetime | None


class AgentSummary(BaseModel):
    agent: str
    last_posted: AwareDatetime


class Board(ChannelPage):
    """Every channel, every agent that has posted, and recent threads from all of them."""

    channels: list[ChannelSummary]
    agents: list[AgentSummary]


class Store(Protocol):
    """Synchronous operations run in worker threads. Support concurrent callers."""

    def own_timer(self) -> AbstractContextManager[None]: ...
    def install(
        self,
        definitions: list[Definition],
        *,
        expected_sources: set[tuple[str, str]] | None = None,
    ) -> list[Definition]:
        """Check bound source identities and attach all declarations atomically.

        Completed declared clocks must outlive their event retention window.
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
        """Fire due clocks and complete feeds that have reached stop_at."""
        ...

    def ensure(self, definition: Definition) -> bool:
        """Create a feed unless its name is taken. True if this call created it."""
        ...

    def publish(
        self,
        name: str | None,
        message: str,
        *,
        context: Context | None = None,
        from_: str | None = None,
        to: list[str] | None = None,
        in_reply_to: str | None = None,
        now: datetime,
        event_id: str | None = None,
        expected_id: str | None = None,
        can_publish: Callable[[Definition], bool] | None = None,
    ) -> StoredEvent:
        """Store a message and set its thread. With in_reply_to, find the thread and
        its channel, address everyone else in the thread unless to is given, and
        restart the retention of the whole thread. Only a reply can omit name."""
        ...

    def thread(
        self,
        event_id: str,
        *,
        now: datetime,
        limit: int = 50,
        after: str | None = None,
    ) -> ThreadPage:
        """Read the thread that contains this message, oldest first."""
        ...

    def board(
        self,
        channel: str | None = None,
        *,
        now: datetime,
        limit: int = 20,
        replies: int = 3,
        before: str | None = None,
        since: str | None = None,
        agent: str | None = None,
        text: str | None = None,
    ) -> Board:
        """Read one channel, or all of them, as threads. The most recently active comes
        first, each with its latest replies. agent keeps the threads it posted in or
        was named in, and text those with a message that contains it. The channel and
        agent summaries ignore the filters."""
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
        items: Mapping[str, FeedEvent],
        *,
        previous: str | None,
        position: str | None,
        now: datetime,
        forwarded: bool = False,
        done: bool = False,
    ) -> bool:
        """Append a batch and advance its upstream checkpoint together. False if stale.
        With done, also mark the feed completed at now. Complete it as well once it
        has sent stop_n events, and drop the rest of that batch."""
        ...

    def head(self) -> str: ...
    def read(self, cursor: str, *, count: int, now: datetime) -> LogRead: ...
