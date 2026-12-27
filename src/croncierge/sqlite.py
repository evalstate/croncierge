"""Feed settings, producer checkpoints and one ordered event log for SQLite and PostgreSQL."""

from __future__ import annotations

import json
import logging
import sqlite3
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable, Iterator, Mapping, Sized
from contextlib import AbstractContextManager, closing
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any, Protocol
from uuid import uuid4

from fastmcp_events.extension import Event
from fastmcp_events.log import LogRead
from pydantic import TypeAdapter

from .definitions import ClockConfig, Definition
from .events import CLOCK_FIRED, ClockFired, FeedEvent, Published
from .feeds import _FORWARDED, FeedCheck, NamedEvent
from .messages import MESSAGE_EVENT
from .models import Context, Schedule, Topic
from .storage import (
    AgentSummary,
    Board,
    ChannelSummary,
    History,
    Post,
    StoredEvent,
    Thread,
    ThreadPage,
)
from .store import SQLiteFile

logger = logging.getLogger(__name__)
PREVIEW = 1000


class Transaction(Protocol):
    """Shared DB-API subset. Question marks in SQL are bind parameters only."""

    def execute(self, query: str, params: tuple = (), /) -> Any: ...
    def executemany(self, query: str, params: Iterable[tuple], /) -> object: ...
    def rollback(self) -> None: ...


def _parse(name: str, identity: str, body: str) -> Definition:
    try:
        feed = Definition.model_validate_json(body)
    except ValueError:
        raise ValueError(f"Cannot read stored feed {name}.") from None
    if feed.name != name or feed.id != identity:
        raise ValueError(f"Stored feed identity does not match {name}.")
    return feed


def _refusal(feed: Definition, allowed: bool) -> str:
    """Tell a sender why the feed refused a message and what to do next."""
    if not allowed:
        return (
            f"Feed {feed.name!r} is of type {feed.type} and does not accept messages. "
            "Post to a channel instead."
        )
    if feed.completed_at:
        return f"Feed {feed.name!r} has completed and no longer accepts messages."
    return f"Feed {feed.name!r} is paused. Resume it with update_feed and paused=false."


def _lookup(db: Transaction, name: str, expected_id: str | None = None) -> Definition:
    row = db.execute(
        "SELECT id,body FROM feeds WHERE name=? AND state!='invalid'", (name,)
    ).fetchone()
    if row is None:
        alias = db.execute(
            "SELECT name FROM feeds WHERE state!='invalid' AND "
            "(catalog=? OR substr(catalog,1,?)=?) ORDER BY name LIMIT 1",
            (name, len(name) + 1, name + ":"),
        ).fetchone()
        if alias:
            raise ValueError(
                f"Source {name!r} is configured as {alias[0]!r}. Use that feed name."
            )
        raise ValueError(
            f"Feed {name!r} not found. Call list_feeds for existing names."
        )
    if expected_id is not None and expected_id != row[0]:
        raise ValueError(f"Feed {name!r} has been replaced. Get the new feed first.")
    return _parse(name, *row)


def _save(db: Transaction, feed: Definition, *, new: bool = False) -> None:
    deadline = (
        feed.clock.next_at.timestamp() if feed.clock and not feed.paused else None
    )
    # An end time is absolute, so it also ends a paused feed.
    if feed.stop_at and not feed.completed_at:
        deadline = feed.stop_at.timestamp()
    ttl = feed.lifetime.total_seconds() if feed.lifetime else None
    state = "complete" if feed.completed_at else "paused" if feed.paused else "active"
    # Keep the original unique key at the default interval, including for
    # databases created before configurable feeds. ':' is never a source character.
    catalog = None
    # A finished feed frees its source for a new one.
    if not feed.completed_at and (public := feed.public_source):
        source, seconds = public
        catalog = source.key
        if seconds != source.default_seconds:
            catalog += f":{float(seconds)}"
    fields = (feed.id, feed.model_dump_json(), state, deadline, ttl, catalog, feed.name)
    # Writers are serialized on both backends. Check catalog collisions before
    # updating, since an integrity error aborts the transaction on PostgreSQL.
    if catalog is not None:
        existing = db.execute(
            "SELECT name FROM feeds WHERE catalog=?", (catalog,)
        ).fetchone()
        if existing and (new or existing[0] != feed.name):
            raise ValueError(
                f"Catalog source {catalog.partition(':')[0]!r} already has a feed named "
                f"{existing[0]!r}. Call get_feed for its subscription."
            )
    if new:
        if not db.execute(
            "INSERT INTO feeds(id,body,state,deadline,ttl,catalog,name) "
            "VALUES(?,?,?,?,?,?,?) ON CONFLICT DO NOTHING",
            fields,
        ).rowcount:
            raise ValueError(
                f"Feed {feed.name!r} already exists. Call get_feed or choose a different name."
            )
    else:
        db.execute(
            "UPDATE feeds SET id=?,body=?,state=?,deadline=?,ttl=?,catalog=? WHERE name=?",
            fields,
        )


def _set_sources(db: Transaction, feed: Definition) -> None:
    db.execute("DELETE FROM routes WHERE target=?", (feed.name,))
    for source in feed.sources:
        _lookup(db, source)
        db.execute("INSERT INTO routes(source,target) VALUES(?,?)", (source, feed.name))
    # UNION visits a node once even if several routes lead to it.
    if db.execute(
        """
        WITH RECURSIVE downstream(name) AS (
            SELECT target FROM routes WHERE source=?
            UNION SELECT target FROM routes JOIN downstream ON source=downstream.name
        ) SELECT 1 FROM downstream WHERE name=?
    """,
        (feed.name, feed.name),
    ).fetchone():
        raise ValueError("Aggregate feeds cannot form a cycle.")


def _append(db: Transaction, item: StoredEvent, *, forwarded: bool = False) -> bool:
    """Record each destination once. Every copy has its own expiry and identity.
    False if the source has already recorded this event."""
    if db.execute(
        "SELECT 1 FROM entries WHERE event_id=?", (item.event_id,)
    ).fetchone():
        return False
    data = item.data
    stamp = item.timestamp.timestamp()
    targets = db.execute(
        """
        WITH RECURSIVE receivers(name) AS (
            VALUES(CAST(? AS TEXT))
            UNION
            SELECT target FROM routes JOIN receivers ON source=receivers.name
            JOIN feeds ON feeds.name=target WHERE state='active'
        ) SELECT name,id,ttl FROM receivers JOIN feeds USING(name) ORDER BY name!=?,name
    """,
        (data.feed, data.feed),
    )
    for name, identity, ttl in targets:
        event = item
        if name != data.feed:
            # An inbox may outlive the source's deduplication window.
            copy_id = f"{identity}:{sha256(item.event_id.encode()).hexdigest()}"
            if db.execute(
                "SELECT 1 FROM entries WHERE event_id=?", (copy_id,)
            ).fetchone():
                continue
            copy = data.model_copy(update={"feed": name, "source": data.feed})
            event = StoredEvent(event_id=copy_id, timestamp=item.timestamp, data=copy)
        db.execute(
            "INSERT INTO entries(feed,event_id,expires,body,forwarded) VALUES(?,?,?,?,?)",
            (
                name,
                event.event_id,
                stamp + ttl if ttl is not None else None,
                event.model_dump_json(),
                int(forwarded),
            ),
        )
    return True


def _locate(db: Transaction, event_id: str, now: datetime) -> tuple[str, str]:
    """Find a message's channel and thread. A message starts a thread by itself."""
    row = db.execute(
        """SELECT body,thread FROM entries LEFT JOIN posts USING(event_id)
        WHERE event_id=? AND (expires IS NULL OR expires>?)""",
        (event_id, now.timestamp()),
    ).fetchone()
    if row is None:
        raise ValueError("Message not found. It may have expired or been deleted.")
    data = StoredEvent.model_validate_json(row[0]).data
    if data.type != MESSAGE_EVENT:
        raise ValueError(
            f"{data.type} events have no thread. Post to a channel to discuss one."
        )
    if data.source is not None:
        raise ValueError(
            f"This is a copy kept by {data.feed!r}. Use the original message"
            + (f", or its thread {t!r}." if (t := data.payload.get("thread")) else ".")
        )
    return data.feed, row[1] or event_id


def _participants(db: Transaction, thread: str) -> list[str]:
    """Everyone who has posted in a thread or been addressed there, in order."""
    names: dict[str, None] = {}
    for (body,) in db.execute(
        """SELECT body FROM entries LEFT JOIN posts USING(event_id)
        WHERE thread=? OR event_id=? ORDER BY seq""",
        (thread, thread),
    ).fetchall():
        message = Published.model_validate(
            StoredEvent.model_validate_json(body).data.payload
        )
        if message.from_:
            names[message.from_] = None
        names.update(dict.fromkeys(message.to or ()))
    return list(names)


def _channels(db: Transaction) -> list[str]:
    names = []
    for name, identity, body in db.execute(
        "SELECT name,id,body FROM feeds WHERE state!='invalid' ORDER BY name"
    ).fetchall():
        try:
            if _parse(name, identity, body).type == "channel":
                names.append(name)
        except ValueError:
            logger.error("Ignoring unreadable feed %s", name)
    return names


def _marks(values: Sized) -> str:
    """Bind parameters for IN. NULL keeps an empty list valid and matches nothing."""
    return ",".join("?" * len(values)) or "NULL"


def _batches(values: Iterable[int]) -> Iterator[tuple[int, ...]]:
    items = tuple(values)
    for start in range(0, len(items), 500):
        yield items[start : start + 500]


def _bodies(db: Transaction, seqs: Iterable[int]) -> dict[int, StoredEvent]:
    return {
        seq: StoredEvent.model_validate_json(body)
        for batch in _batches(seqs)
        for seq, body in db.execute(
            f"SELECT seq,body FROM entries WHERE seq IN ({_marks(batch)})", batch
        ).fetchall()
    }


def _shown(seqs: list[int], replies: int) -> set[int]:
    """The first message, the latest replies and the latest activity."""
    return {seqs[0], seqs[-1], *seqs[max(len(seqs) - replies, 0) :]}


def _matching(
    db: Transaction,
    threads: dict[str, list[int]],
    agent: str | None,
    text: str | None,
) -> set[str]:
    """Threads that involve an agent and contain some text, ignoring case."""
    roots = {seq: root for root, seqs in threads.items() for seq in seqs}
    involved, worded = set(), set()
    wanted = text.casefold() if text is not None else ""
    for batch in _batches(roots):
        for seq, event in _bodies(db, batch).items():
            post = _post(event)
            if agent is None or agent == post.from_ or agent in (post.to or ()):
                involved.add(roots[seq])
            if wanted in post.message.casefold():
                worded.add(roots[seq])
    return involved & worded


def _post(event: StoredEvent, *, short: bool = False) -> Post:
    """Lists show the start of a long message, to spare the reader's context."""
    message = Published.model_validate(event.data.payload)
    text, context = message.message, message.context or None
    cut = short and (len(text) > PREVIEW or context is not None)
    return Post(
        message_id=event.event_id,
        from_=message.from_,
        to=message.to,
        in_reply_to=message.in_reply_to,
        posted_at=event.timestamp,
        message=text[:PREVIEW] if short else text,
        context=None if short else context,
        shortened=cut,
    )


def _page(
    db: Transaction,
    feed: Definition,
    where: str,
    params: tuple,
    *,
    now: datetime,
    limit: int,
    after: str | None,
) -> History:
    """Read a feed oldest first. A cursor marks a position in that feed."""
    if not 1 <= limit <= 100:
        raise ValueError("Use a page size between 1 and 100.")
    start = 0
    if after is not None:
        identity, _, value = after.rpartition(":")
        if identity != feed.id or not _valid_number(value):
            raise ValueError("Use a history cursor returned for this feed.")
        start = int(value)
    rows = db.execute(
        f"""SELECT seq,body FROM entries WHERE feed=? AND seq>?
        AND (expires IS NULL OR expires>?) {where} ORDER BY seq LIMIT ?""",
        (feed.name, start, now.timestamp(), *params, limit + 1),
    ).fetchall()
    return History(
        events=[StoredEvent.model_validate_json(body) for _, body in rows[:limit]],
        next_cursor=f"{feed.id}:{rows[limit - 1][0]}" if len(rows) > limit else None,
    )


def _legacy_schedule(db: Transaction, schedule: Schedule) -> Definition:
    """Preserve resolved times, including a snooze, without re-parsing relative rules."""
    name = schedule.name
    try:
        TypeAdapter(Topic).validate_python(name)
    except ValueError:
        name = f"clock-{schedule.id}"
    while db.execute("SELECT 1 FROM feeds WHERE name=?", (name,)).fetchone():
        name = f"clock-{uuid4().hex}"
    rule = schedule.rule
    config = ClockConfig(
        when=rule.when,
        timezone=rule.timezone,
        note=schedule.note,
        context=schedule.context,
        start=rule.first.isoformat() if rule.recurring else None,
        stop_at=rule.until.isoformat() if rule.until else None,
    )
    return Definition(
        id=schedule.id,
        name=name,
        type="clock",
        clock=schedule,
        config=config.model_dump(mode="json"),
        paused=schedule.paused,
    )


_SCHEMA = """
        CREATE TABLE IF NOT EXISTS feeds (
            name TEXT PRIMARY KEY, id TEXT NOT NULL UNIQUE, body TEXT NOT NULL,
            state TEXT NOT NULL, deadline DOUBLE PRECISION, ttl DOUBLE PRECISION, catalog TEXT UNIQUE,
            position TEXT
        );
        CREATE INDEX IF NOT EXISTS feed_due ON feeds(deadline) WHERE deadline IS NOT NULL;
        CREATE INDEX IF NOT EXISTS feed_complete ON feeds(state) WHERE state='complete';
        CREATE TABLE IF NOT EXISTS feed_polls (
            id TEXT PRIMARY KEY REFERENCES feeds(id) ON DELETE CASCADE,
            revision INTEGER, cadence DOUBLE PRECISION NOT NULL, checked DOUBLE PRECISION, success DOUBLE PRECISION,
            retry_after DOUBLE PRECISION NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS feed_failures (
            id TEXT PRIMARY KEY REFERENCES feeds(id) ON DELETE CASCADE, reason TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS feed_counts (
            id TEXT PRIMARY KEY REFERENCES feeds(id) ON DELETE CASCADE, sent BIGINT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS declared_clocks (
            name TEXT PRIMARY KEY REFERENCES feeds(name) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS routes (
            source TEXT NOT NULL, target TEXT NOT NULL REFERENCES feeds(name) ON DELETE CASCADE,
            PRIMARY KEY(source,target)
        );
        CREATE INDEX IF NOT EXISTS routes_target ON routes(target);
        CREATE TABLE IF NOT EXISTS entries (
            seq {sequence}, feed TEXT NOT NULL REFERENCES feeds(name) ON DELETE CASCADE,
            event_id TEXT UNIQUE NOT NULL, expires DOUBLE PRECISION, body TEXT NOT NULL, forwarded INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS posts (
            event_id TEXT PRIMARY KEY REFERENCES entries(event_id) ON DELETE CASCADE,
            thread TEXT NOT NULL, sender TEXT
        );
        CREATE INDEX IF NOT EXISTS post_thread ON posts(thread);
        CREATE TABLE IF NOT EXISTS amenity_records (
            seq {record_sequence}, amenity TEXT NOT NULL, kind TEXT NOT NULL, key TEXT NOT NULL,
            body TEXT NOT NULL, expires DOUBLE PRECISION, created BIGINT, UNIQUE(amenity,kind,key)
        );
        CREATE INDEX IF NOT EXISTS record_expiry ON amenity_records(expires) WHERE expires IS NOT NULL;
        CREATE TABLE IF NOT EXISTS amenity_timers (
            amenity TEXT NOT NULL, handler TEXT NOT NULL, key TEXT NOT NULL,
            due DOUBLE PRECISION NOT NULL, PRIMARY KEY(amenity,handler,key)
        );
        CREATE INDEX IF NOT EXISTS timer_due ON amenity_timers(due);
        CREATE INDEX IF NOT EXISTS feed_history ON entries(feed,seq);
        CREATE INDEX IF NOT EXISTS feed_expiry ON entries(expires) WHERE expires IS NOT NULL;
    """


class SQLStore(ABC):
    """Common single-operator broker. Reads use a snapshot, writes serialize."""

    epoch: str
    _head_query: str
    # Compares one top-level field of a record's JSON body with a JSON value.
    _field_equals: str

    @abstractmethod
    def _transaction(
        self, *, write: bool = False
    ) -> AbstractContextManager[Transaction]: ...

    @abstractmethod
    def own_timer(self, *, suffix: str = ".lock") -> AbstractContextManager[None]: ...

    def _legacy_tables(self, db: Transaction) -> set[str]:
        return set()

    def _head(self, db: Transaction) -> int:
        row = db.execute(self._head_query).fetchone()
        return row[0] if row else 0

    def install(
        self,
        definitions: list[Definition],
        *,
        expected_sources: set[tuple[str, str]] | None = None,
    ) -> list[Definition]:
        """Run under own_timer on startup. Adopt legacy rows and installed sources once."""
        with self._transaction(write=True) as db:
            for name, identity in expected_sources or ():
                _lookup(db, name, identity)
            tables = self._legacy_tables(db)
            new_routes = []
            for feed in definitions:
                old = db.execute(
                    "SELECT 1 FROM feeds WHERE name=?", (feed.name,)
                ).fetchone()
                if old:
                    previous = _lookup(db, feed.name)
                    if (
                        previous.type != feed.type
                        or previous.inbox != feed.inbox
                        or (
                            feed.type == "installed"
                            and previous.checkpoint_config != feed.checkpoint_config
                        )
                    ):
                        raise ValueError(
                            f"Feed {feed.name} conflicts with a saved feed."
                        )
                    # Operator choices govern direct publishing. Preserve current
                    # settings, progress, deadlines and any pause across restarts.
                    config = (
                        feed.config if feed.type == "installed" else previous.config
                    )
                    if (
                        previous.publishable != feed.publishable
                        or previous.config != config
                    ):
                        _save(
                            db,
                            previous.model_copy(
                                update={
                                    "publishable": feed.publishable,
                                    "config": config,
                                }
                            ),
                        )
                    continue
                _save(db, feed, new=True)
                if feed.sources:
                    new_routes.append(feed)
                if feed.type == "installed" and "feed_positions" in tables:
                    source = (
                        "fastmcp.released"
                        if feed.config.get("source") == "fastmcp"
                        else feed.name
                    )
                    db.execute(
                        "UPDATE feeds SET position=(SELECT position FROM feed_positions WHERE name=?) WHERE name=?",
                        (source, feed.name),
                    )
                    db.execute("DELETE FROM feed_positions WHERE name=?", (source,))
            # Keep completion even after the last event expires. Otherwise the
            # same Python declaration schedules a new alarm on every restart.
            db.executemany(
                "INSERT INTO declared_clocks(name) VALUES(?) ON CONFLICT DO NOTHING",
                ((f.name,) for f in definitions if f.type == "clock"),
            )
            # All sources exist before connecting them, in any insertion order.
            for feed in new_routes:
                _set_sources(db, feed)
            if "schedules" in tables:
                for key, body in db.execute("SELECT id,body FROM schedules").fetchall():
                    try:
                        item = _legacy_schedule(db, Schedule.from_record(key, body))
                    except ValueError:
                        logger.error("Ignoring unreadable legacy schedule %s", key)
                        continue
                    _save(db, item, new=True)
                    db.execute("DELETE FROM schedules WHERE id=?", (key,))
            return [_lookup(db, f.name) for f in definitions]

    def create(self, definition: Definition, *, preview: bool = False) -> Definition:
        with self._transaction(write=True) as db:
            _save(db, definition, new=True)
            if definition.sources:
                _set_sources(db, definition)
            if preview:
                # Validate every constraint against the same database snapshot.
                db.rollback()
        return definition

    def replace(self, previous: Definition, updated: Definition) -> Definition:
        if (previous.name, previous.id, previous.type, previous.inbox) != (
            updated.name,
            updated.id,
            updated.type,
            updated.inbox,
        ):
            raise ValueError("Feed identity, type and inbox mode are fixed.")
        with self._transaction(write=True) as db:
            if _lookup(db, previous.name) != previous:
                raise ValueError(
                    "This feed changed concurrently. Read it again and retry."
                )
            _save(db, updated)
            if previous.sources != updated.sources:
                _set_sources(db, updated)
            if previous.checkpoint_config != updated.checkpoint_config:
                db.execute(
                    "UPDATE feeds SET position=NULL WHERE name=?", (updated.name,)
                )
                db.execute("DELETE FROM feed_polls WHERE id=?", (updated.id,))
        return updated

    def get(self, name: str, *, expected_id: str | None = None) -> Definition:
        with self._transaction() as db:
            return _lookup(db, name, expected_id)

    def list_feeds(self) -> list[Definition]:
        feeds = []
        with self._transaction() as db:
            for name, identity, body in db.execute(
                "SELECT name,id,body FROM feeds WHERE state!='invalid' ORDER BY name"
            ):
                try:
                    feeds.append(_parse(name, identity, body))
                except ValueError:
                    logger.error("Ignoring unreadable feed %s", name)
        return feeds

    def delete(self, name: str, *, expected_id: str | None = None) -> bool:
        with self._transaction(write=True) as db:
            return (
                db.execute(
                    "DELETE FROM feeds WHERE name=? AND (CAST(? AS TEXT) IS NULL OR id=?)",
                    (name, expected_id, expected_id),
                ).rowcount
                == 1
            )

    def tick(self, now: datetime) -> tuple[int, datetime | None]:
        """Commit the event and the next deadline in the same transaction.
        Count the clocks that fired and the feeds that reached their end time."""
        count = 0
        with self._transaction(write=True) as db:
            db.execute("DELETE FROM entries WHERE expires<=?", (now.timestamp(),))
            db.execute(
                "DELETE FROM amenity_records WHERE expires<=?", (now.timestamp(),)
            )
            db.execute("""DELETE FROM feeds WHERE state='complete' AND ttl IS NOT NULL
                AND NOT EXISTS(SELECT 1 FROM declared_clocks WHERE name=feeds.name)
                AND NOT EXISTS(SELECT 1 FROM entries WHERE feed=feeds.name)""")
            rows = db.execute(
                """SELECT name,id,body FROM feeds WHERE deadline<=?
                ORDER BY deadline,name LIMIT 128""",
                (now.timestamp(),),
            ).fetchall()
            for name, identity, body in rows:
                try:
                    feed = _parse(name, identity, body)
                    if feed.stop_at:
                        _save(db, feed.model_copy(update={"completed_at": now}))
                        count += 1
                        continue
                    following = feed.advance(now)
                    clock = feed.clock
                    if clock is None:
                        raise ValueError("Missing clock.")
                    payload = ClockFired(
                        scheduled_for=clock.next_at,
                        note=clock.note,
                        context=clock.context,
                    )
                    item = StoredEvent(
                        event_id=f"{clock.id}:{clock.next_at.isoformat()}",
                        timestamp=now,
                        data=FeedEvent.wrap(name, NamedEvent(CLOCK_FIRED, payload)),
                    )
                except (ValueError, OverflowError):
                    db.execute(
                        "UPDATE feeds SET state='invalid',deadline=NULL WHERE name=?",
                        (name,),
                    )
                    logger.error("Quarantining unreadable clock %s", name)
                    continue
                _append(db, item)
                _save(db, following)
                count += 1
            (deadline,) = db.execute("""SELECT MIN(due) FROM (
                SELECT MIN(deadline) AS due FROM feeds WHERE deadline IS NOT NULL
                UNION ALL SELECT MIN(expires) FROM entries WHERE expires IS NOT NULL
                UNION ALL SELECT MIN(expires) FROM amenity_records WHERE expires IS NOT NULL
            ) AS deadlines""").fetchone()
        return count, datetime.fromtimestamp(
            deadline, UTC
        ) if deadline is not None else None

    def ensure(self, definition: Definition) -> bool:
        with self._transaction(write=True) as db:
            if db.execute(
                "SELECT 1 FROM feeds WHERE name=? OR catalog=? LIMIT 1",
                (definition.name, definition.name),
            ).fetchone():
                return False
            _save(db, definition, new=True)
        return True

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
        event_id = thread = event_id or uuid4().hex
        with self._transaction(write=True) as db:
            if in_reply_to is not None:
                channel, thread = _locate(db, in_reply_to, now)
                if name not in (None, channel):
                    raise ValueError(f"That message is in {channel!r}. Reply there.")
                name = channel
                if to is None:
                    to = [n for n in _participants(db, thread) if n != from_]
            if name is None:
                raise ValueError("Name a channel, or a message to reply to.")
            payload = Published(
                from_=from_,
                to=to,
                in_reply_to=in_reply_to,
                thread=thread,
                message=message,
                context=context or {},
            )
            event = StoredEvent(
                event_id=event_id,
                timestamp=now,
                data=FeedEvent.wrap(name, NamedEvent(MESSAGE_EVENT, payload)),
            )
            feed = _lookup(db, name, expected_id)
            allowed = can_publish(feed) if can_publish is not None else feed.publishable
            if not allowed or feed.paused or feed.completed_at:
                raise ValueError(_refusal(feed, allowed))
            if _append(db, event):
                # A message saved before threads existed joins one when answered.
                for key in {thread, event_id}:
                    db.execute(
                        "INSERT INTO posts(event_id,thread,sender) "
                        "SELECT event_id,?,? FROM entries WHERE event_id=? "
                        "ON CONFLICT DO NOTHING",
                        (thread, from_ if key == event_id else None, key),
                    )
                if in_reply_to is not None:
                    # Expire a thread as a whole, so no answer outlives its question.
                    ttl = feed.lifetime
                    db.execute(
                        "UPDATE entries SET expires=? WHERE event_id IN "
                        "(SELECT event_id FROM posts WHERE thread=?)",
                        ((now + ttl).timestamp() if ttl else None, thread),
                    )
        return event

    def schedule_polls(self, active: list[tuple[Definition, float]]) -> None:
        """Only the broker enables sources. Preserve progress through disable/resume."""
        with self._transaction(write=True) as db:
            db.execute("UPDATE feed_polls SET revision=NULL WHERE revision IS NOT NULL")
            db.executemany(
                """INSERT INTO feed_polls(id,revision,cadence)
                   SELECT id,?,? FROM feeds WHERE id=? AND state='active'
                   ON CONFLICT(id) DO UPDATE SET revision=excluded.revision,
                   cadence=excluded.cadence""",
                ((feed.revision, every, feed.id) for feed, every in active),
            )

    def registered_polls(
        self, *, pending: bool = False
    ) -> list[tuple[Definition, float]]:
        """Snapshot enabled checks. Only their identities and timing leave the store."""
        with self._transaction() as db:
            rows = db.execute(
                """SELECT name,id,body,revision,cadence FROM feeds JOIN feed_polls USING(id)
                   WHERE state='active' AND revision IS NOT NULL"""
                + (" AND checked IS NULL" if pending else "")
                + " ORDER BY id"
            )
            active = []
            for name, identity, body, revision, every in rows:
                try:
                    feed = _parse(name, identity, body)
                except ValueError:
                    logger.error("Ignoring unreadable poll source %s", name)
                    continue
                if feed.revision == revision:
                    active.append((feed, every))
            return active

    def poll_target(
        self, identity: str, revision: int, every: float
    ) -> tuple[Definition, str | None, float | None, float] | None:
        """Fence outdated Dagster definitions before doing any upstream I/O."""
        with self._transaction() as db:
            row = db.execute(
                """SELECT name,body,position,checked,retry_after
                   FROM feeds JOIN feed_polls USING(id)
                   WHERE id=? AND state='active' AND revision=? AND cadence=?""",
                (identity, revision, every),
            ).fetchone()
        if row is None:
            return None
        feed = _parse(row[0], identity, row[1])
        if feed.revision != revision:
            return None
        return feed, row[2], row[3], row[4]

    def due_polls(self, now: float, limit: int) -> list[tuple[Definition, str | None]]:
        with self._transaction() as db:
            rows = db.execute(
                """SELECT name,id,body,position,revision FROM feeds JOIN feed_polls USING(id)
                   WHERE state='active' AND revision IS NOT NULL AND retry_after<=?
                   AND (checked IS NULL OR checked+cadence<=?)
                   ORDER BY checked+cadence NULLS FIRST,id""",
                (now, now),
            )
            due = []
            for name, identity, body, position, revision in rows:
                try:
                    feed = _parse(name, identity, body)
                except ValueError:
                    logger.error("Ignoring unreadable poll source %s", name)
                    continue
                if feed.revision == revision:
                    due.append((feed, position))
                    if len(due) == limit:
                        break
            return due

    def inherited_deadline(self, feed: Definition, every: float) -> float:
        """Keep the sensor's upstream backoff when returning to local execution."""
        with self._transaction() as db:
            row = db.execute(
                "SELECT checked,retry_after FROM feed_polls WHERE id=?",
                (feed.id,),
            ).fetchone()
        return max(row[0] + every, row[1]) if row and row[0] else 0.0

    def poll_status(self, feed: Definition) -> FeedCheck | None:
        with self._transaction() as db:
            row = db.execute(
                """SELECT checked,success,body,reason FROM feed_polls JOIN feeds USING(id)
                   LEFT JOIN feed_failures USING(id) WHERE id=?""",
                (feed.id,),
            ).fetchone()
        if row is None or row[0] is None:
            return None
        # An edit receipt is prepared before the new definition commits.
        if (
            _parse(feed.name, feed.id, row[2]).checkpoint_config
            != feed.checkpoint_config
        ):
            return None
        ok = row[0] == row[1]
        return FeedCheck(
            status="ok" if ok else "retrying",
            error=None if ok else row[3],
            last_success_at=datetime.fromtimestamp(row[1], UTC) if row[1] else None,
        )

    def position(self, definition: Definition) -> str | None:
        with self._transaction() as db:
            row = db.execute(
                "SELECT position FROM feeds WHERE id=?", (definition.id,)
            ).fetchone()
            return row[0] if row else None

    def record(
        self,
        definition: Definition,
        items: Mapping[str, FeedEvent],
        *,
        previous: str | None,
        position: str | None,
        now: datetime,
        forwarded: bool = False,
        poll_retry_after: float | None = None,
        poll_error: str | None = None,
        done: bool = False,
    ) -> bool:
        """Compare the source state after I/O so a stale poll cannot publish."""
        with self._transaction(write=True) as db:
            row = db.execute(
                "SELECT body,position,state FROM feeds WHERE name=? AND id=?",
                (definition.name, definition.id),
            ).fetchone()
            if (
                not row
                or row[2] != "active"
                or row[1] != previous
                or _parse(definition.name, definition.id, row[0]) != definition
                or (definition.stop_at and definition.stop_at <= now)
            ):
                return False
            if poll_retry_after is not None:
                # One atomic acknowledgement covers the check, cursor and all events.
                stamp = now.timestamp()
                if not db.execute(
                    """UPDATE feed_polls SET checked=?,retry_after=?,
                       success=CASE WHEN ?=0 THEN ? ELSE success END
                       WHERE id=? AND revision=?""",
                    (
                        stamp,
                        poll_retry_after,
                        poll_retry_after,
                        stamp,
                        definition.id,
                        definition.revision,
                    ),
                ).rowcount:
                    return False
                db.execute("DELETE FROM feed_failures WHERE id=?", (definition.id,))
                if poll_error:
                    db.execute(
                        "INSERT INTO feed_failures(id,reason) VALUES(?,?)",
                        (definition.id, poll_error),
                    )
            # Different sources may reuse the same upstream item ID after a
            # configuration change. Pause/resume must preserve the namespace.
            namespace = json.dumps(definition.checkpoint_config, sort_keys=True)
            limit = definition.stop_n
            sent = 0
            if items:
                count = db.execute(
                    "SELECT sent FROM feed_counts WHERE id=?", (definition.id,)
                ).fetchone()
                sent = count[0] if count else 0
                if limit:
                    # An edit can lower the limit below what the feed already sent.
                    limit = max(limit, sent + 1)
            for key, data in items.items():
                if data.feed != definition.name or data.source is not None or not key:
                    raise ValueError("An upstream feed can only emit its own events.")
                digest = sha256(f"{namespace}\0{key}".encode()).hexdigest()
                event = StoredEvent(
                    event_id=f"{definition.id}:{digest}", timestamp=now, data=data
                )
                sent += _append(db, event, forwarded=forwarded)
                if sent == limit:
                    done = True
                    break
            if items:
                db.execute(
                    """INSERT INTO feed_counts(id,sent) VALUES(?,?)
                       ON CONFLICT(id) DO UPDATE SET sent=excluded.sent""",
                    (definition.id, sent),
                )
            db.execute(
                "UPDATE feeds SET position=? WHERE id=?", (position, definition.id)
            )
            if done:
                _save(db, definition.model_copy(update={"completed_at": now}))
                if definition.type == "installed":
                    # Reattaching the same declaration must not start it again.
                    db.execute(
                        "INSERT INTO declared_clocks(name) VALUES(?) ON CONFLICT DO NOTHING",
                        (definition.name,),
                    )
        return True

    def history(
        self,
        name: str,
        *,
        now: datetime,
        limit: int = 50,
        after: str | None = None,
        expected_id: str | None = None,
    ) -> History:
        with self._transaction() as db:
            feed = _lookup(db, name, expected_id)
            return _page(db, feed, "", (), now=now, limit=limit, after=after)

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
        start, end = self._board_position(since), self._board_position(before)
        with self._transaction() as db:
            if channel is None:
                names = _channels(db)
            else:
                feed = _lookup(db, channel)
                if feed.type != "channel":
                    raise ValueError(
                        f"Feed {channel!r} is of type {feed.type}. "
                        "Read it with list_events."
                    )
                names = [channel]
            # A message saved before threads existed is a thread of its own.
            rows = db.execute(
                f"""SELECT seq,feed,COALESCE(thread,event_id),sender FROM entries
                LEFT JOIN posts USING(event_id) WHERE feed IN ({_marks(names)})
                AND (expires IS NULL OR expires>?) ORDER BY seq""",
                (*names, now.timestamp()),
            ).fetchall()
            threads: dict[str, list[int]] = {}
            last_in: dict[str, int] = {}
            last_by: dict[str, int] = {}
            counts: dict[str, list[int]] = {name: [0, 0] for name in names}
            homes: dict[str, str] = {}
            for seq, name, root, author in rows:
                counts[name][0] += root not in threads
                counts[name][1] += 1
                threads.setdefault(root, []).append(seq)
                homes[root] = name
                last_in[name] = seq
                if author:
                    last_by[author] = seq
            found = [
                (seqs[-1], root)
                for root, seqs in threads.items()
                if seqs[-1] > (start or 0) and (end is None or seqs[-1] < end)
            ]
            if agent is not None or text is not None:
                matching = _matching(db, threads, agent, text)
                found = [item for item in found if item[1] in matching]
            found.sort(reverse=True)
            page = found[:limit]
            # Read bodies only for what is shown.
            shown = {seq for _, root in page for seq in _shown(threads[root], replies)}
            bodies = _bodies(db, shown | {*last_in.values(), *last_by.values()})
        views = []
        for latest, root in page:
            seqs = threads[root]
            first = bodies[seqs[0]]
            opening = first if first.event_id == root else None
            answers = seqs[1:] if opening else seqs
            views.append(
                Thread(
                    thread=root,
                    channel=homes[root],
                    message=_post(opening, short=True) if opening else None,
                    reply_count=len(answers),
                    latest_replies=[
                        _post(bodies[seq], short=True)
                        for seq in answers[max(len(answers) - replies, 0) :]
                    ],
                    last_activity=bodies[latest].timestamp,
                )
            )
        newest = max(start or 0, rows[-1][0] if rows else 0)
        return Board(
            threads=views,
            newest=f"{self.epoch}:{newest}",
            older=f"{self.epoch}:{page[-1][0]}" if len(found) > limit else None,
            channels=[
                ChannelSummary(
                    channel=name,
                    thread_count=counts[name][0],
                    message_count=counts[name][1],
                    last_activity=bodies[last_in[name]].timestamp
                    if name in last_in
                    else None,
                )
                for name in names
            ],
            agents=[
                AgentSummary(agent=name, last_posted=bodies[seq].timestamp)
                for name, seq in sorted(last_by.items())
            ],
        )

    def _board_position(self, cursor: str | None) -> int | None:
        if cursor is None:
            return None
        epoch, _, value = cursor.rpartition(":")
        if epoch != self.epoch or not _valid_number(value):
            raise ValueError("Use a cursor returned by read_board or read_channel.")
        return int(value)

    def thread(
        self,
        event_id: str,
        *,
        now: datetime,
        limit: int = 50,
        after: str | None = None,
    ) -> ThreadPage:
        with self._transaction() as db:
            channel, thread = _locate(db, event_id, now)
            page = _page(
                db,
                _lookup(db, channel),
                "AND (event_id=? OR event_id IN "
                "(SELECT event_id FROM posts WHERE thread=?))",
                (thread, thread),
                now=now,
                limit=limit,
                after=after,
            )
        return ThreadPage(
            thread=thread,
            channel=channel,
            messages=[_post(event) for event in page.events],
            next_cursor=page.next_cursor,
        )

    def delete_event(
        self, name: str, event_id: str, *, expected_id: str | None = None
    ) -> bool:
        with self._transaction(write=True) as db:
            feed = _lookup(db, name, expected_id)
            if not feed.inbox and feed.type != "channel":
                raise ValueError(
                    "Only an inbox or a channel supports deleting individual events."
                )
            return (
                db.execute(
                    "DELETE FROM entries WHERE feed=? AND event_id=?", (name, event_id)
                ).rowcount
                == 1
            )

    def head(self) -> str:
        with self._transaction() as db:
            return f"{self.epoch}:{self._head(db)}"

    def read(self, cursor: str, *, count: int, now: datetime) -> LogRead:
        """Use the insertion sequence even when the last entry has expired."""
        epoch, _, value = cursor.rpartition(":")
        truncated = epoch != self.epoch or not _valid_number(value)
        start = 0 if truncated else int(value)
        with self._transaction() as db:
            end = self._head(db)
            if start > end:
                start, truncated = end, True
            rows = db.execute(
                """SELECT seq,body,forwarded FROM entries WHERE seq>?
                AND (expires IS NULL OR expires>?) ORDER BY seq LIMIT ?""",
                (start, now.timestamp(), count + 1),
            ).fetchall()
        entries = []
        previous = start
        for seq, body, forwarded in rows[:count]:
            truncated |= seq != previous + 1
            previous = seq
            try:
                item = StoredEvent.model_validate_json(body)
            except ValueError:
                logger.error("Skipping unreadable event at position %s", seq)
                truncated = True
                continue
            event = Event(
                event_id=item.event_id,
                timestamp=item.timestamp,
                data=item.data.model_dump(mode="json"),
                meta={_FORWARDED: True} if forwarded else None,
            )
            entries.append((f"{self.epoch}:{seq}", event))
        more = len(rows) > count
        if not more:
            truncated |= previous < end
        return LogRead(
            entries=entries,
            start=f"{self.epoch}:{start}",
            cursor=f"{self.epoch}:{previous if more else end}",
            truncated=truncated,
            more=more,
        )


class SQLiteStore(SQLiteFile, SQLStore):
    """A single running server with concurrent transactional readers and writers."""

    _field_equals = "json_extract(body,'$.'||?) IS json_extract(?,'$')"
    _head_query = "SELECT seq FROM sqlite_sequence WHERE name='entries'"
    _schema = """
        CREATE TABLE IF NOT EXISTS broker (id INTEGER PRIMARY KEY CHECK(id=1), epoch TEXT NOT NULL);
        INSERT OR IGNORE INTO broker VALUES(1, lower(hex(randomblob(12))));
    """ + _SCHEMA.format(
        sequence="INTEGER PRIMARY KEY AUTOINCREMENT",
        record_sequence="INTEGER PRIMARY KEY AUTOINCREMENT",
    )

    def __init__(self, path: str | Path, *, existing: bool = False):
        if existing:
            # A sensor must never create a database or migrate an unrelated file.
            self.path = Path(path).expanduser().resolve()
            try:
                with closing(
                    sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)
                ) as db:
                    db.execute("SELECT revision FROM feed_polls LIMIT 0")
                    (self.epoch,) = db.execute("SELECT epoch FROM broker").fetchone()
            except (sqlite3.Error, TypeError, ValueError):
                raise ValueError(
                    "Start Croncierge first and check CRONCIERGE_DB."
                ) from None
            return
        super().__init__(path)
        with self._transaction() as db:
            (self.epoch,) = db.execute("SELECT epoch FROM broker").fetchone()

    def _legacy_tables(self, db: Transaction) -> set[str]:
        return {
            row[0]
            for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }


def _valid_number(value: str) -> bool:
    return (
        value.isascii() and value.isdigit() and len(value) <= 19 and int(value) < 2**63
    )
