"""Saved settings, producer checkpoints and one ordered event log for SQLite and PostgreSQL."""

from __future__ import annotations

import json
import logging
import sqlite3
from abc import ABC, abstractmethod
from collections.abc import Iterable, Mapping, Sequence
from contextlib import AbstractContextManager, closing
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any, Protocol
from uuid import uuid4

from fastmcp_events.extension import Event as LogEvent
from fastmcp_events.log import LogRead
from pydantic import TypeAdapter

from .definitions import ClockConfig, Definition
from .events import CLOCK_FIRED, ClockFired, Event, Published
from .messages import MESSAGE_EVENT
from .models import Context, Schedule, Topic
from .monitors import _FORWARDED, Check, NamedEvent
from .storage import History, Outgoing, StoredEvent
from .store import SQLiteFile

logger = logging.getLogger(__name__)
# How long agents still see a clock or a monitor after it has ended.
LISTED = timedelta(days=1)


class Transaction(Protocol):
    """Shared DB-API subset. Question marks in SQL are bind parameters only."""

    def execute(self, query: str, params: tuple = (), /) -> Any: ...
    def executemany(self, query: str, params: Iterable[tuple], /) -> object: ...
    def rollback(self) -> None: ...


def _parse(name: str, identity: str, body: str) -> Definition:
    try:
        feed = Definition.model_validate_json(body)
    except ValueError:
        raise ValueError(f"Cannot read what is saved as {name}.") from None
    if feed.name != name or feed.id != identity:
        raise ValueError(f"The saved identity does not match {name}.")
    return feed


def _refusal(feed: Definition) -> str:
    """Tell a sender why a message was refused and what to do next."""
    if feed.completed_at:
        return f"{feed.name!r} has completed and no longer accepts messages."
    if feed.type == "channel":
        return (
            f"The channel {feed.name!r} is paused. "
            "Resume it with update_channel and paused=false."
        )
    return f"{feed.name!r} is paused."


def _wrong_type(feed: Definition) -> str:
    return f"{feed.name!r} is of type {feed.type}. Post to a channel instead."


def _group(kind: str) -> str:
    """Names are unique within a group, which is what one plugin offers. The last group
    is everything that watches a source. Agents subscribe to one group at a time, so
    nothing sent in another reaches them under a name they trust."""
    return kind if kind in ("channel", "clock") else "feed"


def _named(db: Transaction, name: str) -> list[Definition]:
    """Every readable feed with this name. Different groups can use the same one."""
    rows = db.execute(
        "SELECT id,body FROM feeds WHERE title=? AND state!='invalid' ORDER BY grouping",
        (name,),
    ).fetchall()
    feeds, unreadable = [], None
    for row in rows:
        try:
            feeds.append(_parse(name, *row))
        except ValueError as error:
            unreadable = error
    if unreadable and not feeds:
        raise unreadable
    return feeds


def _choose(name: str, feeds: list[Definition]) -> Definition:
    if len(feeds) > 1:
        kinds = ", ".join(sorted(f.type for f in feeds))
        raise ValueError(
            f"Several things are named {name!r}: {kinds}. Name the plugin too."
        )
    return feeds[0]


def _lookup(
    db: Transaction,
    name: str,
    expected_id: str | None = None,
    *,
    group: str | None = None,
) -> Definition:
    if group is None:
        feeds = _named(db, name)
    else:
        rows = db.execute(
            """SELECT id,body FROM feeds WHERE title=? AND grouping=?
            AND state!='invalid'""",
            (name, group),
        ).fetchall()
        feeds = [_parse(name, *row) for row in rows]
    if not feeds:
        alias = db.execute(
            "SELECT title FROM feeds WHERE state!='invalid' AND "
            "(catalog=? OR substr(catalog,1,?)=?) ORDER BY title LIMIT 1",
            (name, len(name) + 1, name + ":"),
        ).fetchone()
        if alias:
            raise ValueError(
                f"Source {name!r} is configured as {alias[0]!r}. Use that name."
            )
        raise ValueError(f"Nothing is named {name!r}.")
    if expected_id is None:
        return _choose(name, feeds)
    for feed in feeds:
        if feed.id == expected_id:
            return feed
    raise ValueError(f"{name!r} has been replaced. Get the new one first.")


def _key(db: Transaction, feed: Definition) -> str:
    """Events refer to a feed by this key. It equals the name unless another
    group was already using that name."""
    (key,) = db.execute("SELECT name FROM feeds WHERE id=?", (feed.id,)).fetchone()
    return key


def _save(
    db: Transaction, feed: Definition, *, new: bool = False, group: str | None = None
) -> None:
    """Pass a group when a plugin creates a feed of its own type."""
    deadline = (
        feed.clock.next_at.timestamp() if feed.clock and not feed.paused else None
    )
    # An end time is absolute, so it also ends a paused feed.
    if feed.stop_at and not feed.completed_at:
        deadline = feed.stop_at.timestamp()
    if feed.completed_at:
        deadline = (feed.completed_at + LISTED).timestamp()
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
    fields = (feed.id, feed.model_dump_json(), state, deadline, ttl, catalog)
    # Writers are serialized on both backends. Check catalog collisions before
    # updating, since an integrity error aborts the transaction on PostgreSQL.
    if catalog is not None:
        existing = db.execute(
            "SELECT title,id FROM feeds WHERE catalog=?", (catalog,)
        ).fetchone()
        if existing and (new or existing[1] != feed.id):
            raise ValueError(
                f"A monitor already watches {catalog.partition(':')[0]!r}. It is named "
                f"{existing[0]!r}. Call get_monitor for its subscription."
            )
    if new:
        group = group or _group(feed.type)
        # ':' is never part of a name, so this can't match another feed's key.
        taken = db.execute("SELECT 1 FROM feeds WHERE name=?", (feed.name,)).fetchone()
        key = f"{group}:{feed.name}" if taken else feed.name
        if not db.execute(
            "INSERT INTO feeds(id,body,state,deadline,ttl,catalog,name,title,grouping) "
            "VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING",
            (*fields, key, feed.name, group),
        ).rowcount:
            raise ValueError(f"{feed.name!r} already exists. Choose a different name.")
    else:
        db.execute(
            "UPDATE feeds SET id=?,body=?,state=?,deadline=?,ttl=?,catalog=? WHERE id=?",
            (*fields, feed.id),
        )


def _append(
    db: Transaction, item: StoredEvent, key: str, *, forwarded: bool = False
) -> bool:
    """Record an event in the feed that has this key. False if it's already recorded."""
    (ttl,) = db.execute("SELECT ttl FROM feeds WHERE name=?", (key,)).fetchone()
    return (
        db.execute(
            """INSERT INTO entries(feed,event_id,expires,body,forwarded)
            VALUES(?,?,?,?,?) ON CONFLICT(event_id) DO NOTHING""",
            (
                key,
                item.event_id,
                item.timestamp.timestamp() + ttl if ttl is not None else None,
                item.model_dump_json(),
                int(forwarded),
            ),
        ).rowcount
        == 1
    )


def _pass_on(
    db: Transaction, item: StoredEvent, plugin: str, *, forwarded: bool = False
) -> None:
    """Leave an event for the server to give to FastMCP. It's saved with whatever caused
    it, which can happen in another process, and only until the server takes it."""
    db.execute(
        "INSERT INTO outgoing(amenity,body,forwarded) VALUES(?,?,?)",
        (plugin, item.model_dump_json(), int(forwarded)),
    )


def _definitions(db: Transaction) -> list[Definition]:
    feeds = []
    for name, identity, body in db.execute(
        """SELECT title,id,body FROM feeds WHERE state!='invalid'
        ORDER BY title,grouping"""
    ).fetchall():
        try:
            feeds.append(_parse(name, identity, body))
        except ValueError:
            logger.error("Ignoring unreadable feed %s", name)
    return feeds


def _delete(db: Transaction, name: str, expected_id: str | None) -> bool:
    if expected_id is None:
        rows = db.execute("SELECT id FROM feeds WHERE title=?", (name,)).fetchall()
        if len(rows) > 1:
            expected_id = _lookup(db, name).id
        elif rows:
            expected_id = rows[0][0]
    return (
        db.execute(
            "DELETE FROM feeds WHERE title=? AND id=?", (name, expected_id)
        ).rowcount
        == 1
    )


def _delete_event(
    db: Transaction, name: str, event_id: str, expected_id: str | None = None
) -> bool:
    feed = _lookup(db, name, expected_id)
    if feed.type != "channel":
        raise ValueError("Only messages in a channel can be deleted one by one.")
    return (
        db.execute(
            "DELETE FROM entries WHERE feed=? AND event_id=?",
            (_key(db, feed), event_id),
        ).rowcount
        == 1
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
            raise ValueError("Use a cursor that list_events returned for this name.")
        start = int(value)
    rows = db.execute(
        f"""SELECT seq,body FROM entries WHERE feed=? AND seq>?
        AND (expires IS NULL OR expires>?) {where} ORDER BY seq LIMIT ?""",
        (_key(db, feed), start, now.timestamp(), *params, limit + 1),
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
    while db.execute(
        "SELECT 1 FROM feeds WHERE title=? AND grouping='clock'", (name,)
    ).fetchone():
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


# Tables keep the names they were created with. A feed is a channel, clock, board or
# monitor, and an amenity is a plugin.
_SCHEMA = """
        CREATE TABLE IF NOT EXISTS feeds (
            name TEXT PRIMARY KEY, id TEXT NOT NULL UNIQUE, body TEXT NOT NULL,
            state TEXT NOT NULL, deadline DOUBLE PRECISION, ttl DOUBLE PRECISION, catalog TEXT UNIQUE,
            position TEXT, title TEXT, grouping TEXT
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
        CREATE TABLE IF NOT EXISTS entries (
            seq {sequence}, feed TEXT NOT NULL REFERENCES feeds(name) ON DELETE CASCADE,
            event_id TEXT UNIQUE NOT NULL, expires DOUBLE PRECISION, body TEXT NOT NULL, forwarded INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS outgoing (
            seq {outgoing_sequence}, amenity TEXT NOT NULL, body TEXT NOT NULL,
            forwarded INTEGER NOT NULL
        );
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


def _name_feeds(db: Transaction) -> None:
    """Databases from before groups have one feed per name, which is also its key. Fill
    in the new columns there, and leave events as they are."""
    for key, body in db.execute(
        "SELECT name,body FROM feeds WHERE title IS NULL"
    ).fetchall():
        try:
            kind = Definition.model_validate_json(body).type
        except ValueError:
            kind = ""
        db.execute(
            "UPDATE feeds SET title=?,grouping=? WHERE name=?", (key, _group(kind), key)
        )
    db.execute("CREATE UNIQUE INDEX IF NOT EXISTS feed_names ON feeds(title,grouping)")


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

    def install(self, definitions: list[Definition]) -> list[Definition]:
        """Run under own_timer on startup. Adopt legacy rows and installed sources once."""
        with self._transaction(write=True) as db:
            tables = self._legacy_tables(db)
            for feed in definitions:
                group = _group(feed.type)
                old = db.execute(
                    "SELECT 1 FROM feeds WHERE title=? AND grouping=?",
                    (feed.name, group),
                ).fetchone()
                if old:
                    previous = _lookup(db, feed.name, group=group)
                    if previous.type != feed.type or (
                        feed.type == "installed"
                        and previous.checkpoint_config != feed.checkpoint_config
                    ):
                        raise ValueError(f"{feed.name} conflicts with something saved.")
                    # Preserve current settings, progress, deadlines and any pause
                    # across restarts.
                    config = (
                        feed.config if feed.type == "installed" else previous.config
                    )
                    if previous.config != config:
                        _save(db, previous.model_copy(update={"config": config}))
                    continue
                _save(db, feed, new=True)
                if feed.type == "installed" and "feed_positions" in tables:
                    source = (
                        "fastmcp.released"
                        if feed.config.get("source") == "fastmcp"
                        else feed.name
                    )
                    db.execute(
                        "UPDATE feeds SET position=(SELECT position FROM feed_positions WHERE name=?) WHERE id=?",
                        (source, feed.id),
                    )
                    db.execute("DELETE FROM feed_positions WHERE name=?", (source,))
            # Keep completion even after the last event expires. Otherwise the
            # same Python declaration schedules a new alarm on every restart.
            db.executemany(
                "INSERT INTO declared_clocks(name) VALUES(?) ON CONFLICT DO NOTHING",
                [
                    (_key(db, _lookup(db, f.name, group="clock")),)
                    for f in definitions
                    if f.type == "clock"
                ],
            )
            if "schedules" in tables:
                for key, body in db.execute("SELECT id,body FROM schedules").fetchall():
                    try:
                        item = _legacy_schedule(db, Schedule.from_record(key, body))
                    except ValueError:
                        logger.error("Ignoring unreadable legacy schedule %s", key)
                        continue
                    _save(db, item, new=True)
                    db.execute("DELETE FROM schedules WHERE id=?", (key,))
            return [_lookup(db, f.name, group=_group(f.type)) for f in definitions]

    def group_feeds(self, kind: str) -> None:
        """Give a plugin's feeds their own group, for databases from before groups."""
        old = f"grouping='feed' AND {self._field_equals}"
        params = ("type", json.dumps(kind))
        with self._transaction() as db:
            if not db.execute(
                f"SELECT 1 FROM feeds WHERE {old} LIMIT 1", params
            ).fetchone():
                return
        with self._transaction(write=True) as db:
            db.execute(f"UPDATE feeds SET grouping=? WHERE {old}", (kind, *params))

    def create(self, definition: Definition, *, preview: bool = False) -> Definition:
        with self._transaction(write=True) as db:
            _save(db, definition, new=True)
            if preview:
                # Validate every constraint against the same database snapshot.
                db.rollback()
        return definition

    def replace(self, previous: Definition, updated: Definition) -> Definition:
        if (previous.name, previous.id, previous.type) != (
            updated.name,
            updated.id,
            updated.type,
        ):
            raise ValueError("Identity and type are fixed.")
        with self._transaction(write=True) as db:
            if _lookup(db, previous.name, previous.id) != previous:
                raise ValueError("This changed concurrently. Read it again and retry.")
            _save(db, updated)
            if previous.checkpoint_config != updated.checkpoint_config:
                db.execute("UPDATE feeds SET position=NULL WHERE id=?", (updated.id,))
                db.execute("DELETE FROM feed_polls WHERE id=?", (updated.id,))
        return updated

    def get(self, name: str, *, expected_id: str | None = None) -> Definition:
        with self._transaction() as db:
            return _lookup(db, name, expected_id)

    def list_feeds(self) -> list[Definition]:
        with self._transaction() as db:
            return _definitions(db)

    def delete(self, name: str, *, expected_id: str | None = None) -> bool:
        with self._transaction(write=True) as db:
            return _delete(db, name, expected_id)

    def tick(
        self, now: datetime, *, clocks: bool = True
    ) -> tuple[int, datetime | None]:
        """Commit the event and the next deadline in the same transaction.
        Count the clocks that fired and the feeds that reached their end time.
        Pass clocks=False to leave due clocks waiting."""
        count = 0
        active = "" if clocks else f"AND NOT ({self._field_equals})"
        kind = () if clocks else ("type", '"clock"')
        undeclared = "NOT EXISTS(SELECT 1 FROM declared_clocks WHERE name=feeds.name)"
        with self._transaction(write=True) as db:
            db.execute("DELETE FROM entries WHERE expires<=?", (now.timestamp(),))
            db.execute(
                "DELETE FROM amenity_records WHERE expires<=?", (now.timestamp(),)
            )
            db.execute(
                f"""DELETE FROM feeds WHERE state='complete' AND {undeclared}
                AND (deadline IS NULL OR deadline<=?)""",
                (now.timestamp(),),
            )
            rows = db.execute(
                f"""SELECT name,title,id,body FROM feeds
                WHERE deadline<=? AND state!='complete' {active}
                ORDER BY deadline,name LIMIT 128""",
                (now.timestamp(), *kind),
            ).fetchall()
            for key, name, identity, body in rows:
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
                        clock=name,
                        scheduled_for=clock.next_at,
                        note=clock.note,
                        context=clock.context,
                    )
                    item = StoredEvent(
                        event_id=f"{feed.id}:{clock.next_at.isoformat()}",
                        timestamp=now,
                        data=Event.wrap(name, NamedEvent(CLOCK_FIRED, payload)),
                    )
                except (ValueError, OverflowError):
                    db.execute(
                        "UPDATE feeds SET state='invalid',deadline=NULL WHERE name=?",
                        (key,),
                    )
                    logger.error("Quarantining unreadable clock %s", name)
                    continue
                _pass_on(db, item, "clocks")
                _save(db, following)
                count += 1
            (deadline,) = db.execute(
                f"""SELECT MIN(due) FROM (
                SELECT MIN(deadline) AS due FROM feeds WHERE deadline IS NOT NULL
                AND (state!='complete' OR {undeclared}) {active}
                UNION ALL SELECT MIN(expires) FROM entries WHERE expires IS NOT NULL
                UNION ALL SELECT MIN(expires) FROM amenity_records WHERE expires IS NOT NULL
            ) AS deadlines""",
                kind,
            ).fetchone()
        return count, datetime.fromtimestamp(
            deadline, UTC
        ) if deadline is not None else None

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
        event_id = event_id or uuid4().hex
        payload = Published(
            from_=from_,
            to=to,
            thread=event_id,
            message=message,
            context=context or {},
        )
        event = StoredEvent(
            event_id=event_id,
            timestamp=now,
            data=Event.wrap(name, NamedEvent(MESSAGE_EVENT, payload)),
        )
        with self._transaction(write=True) as db:
            found = [f for f in _named(db, name) if f.type == "channel"]
            feed = (
                found[0]
                if found and expected_id is None
                else _lookup(db, name, expected_id)
            )
            if feed.type != "channel":
                raise ValueError(_wrong_type(feed))
            if feed.paused:
                raise ValueError(_refusal(feed))
            _append(db, event, _key(db, feed))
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
                """SELECT title,id,body,revision,cadence FROM feeds JOIN feed_polls USING(id)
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
                """SELECT title,body,position,checked,retry_after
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
                """SELECT title,id,body,position,revision FROM feeds JOIN feed_polls USING(id)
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

    def poll_status(self, feed: Definition) -> Check | None:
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
        return Check(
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
        items: Mapping[str, Event],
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
                "SELECT body,position,state,name FROM feeds WHERE title=? AND id=?",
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
                if data.name != definition.name or not key:
                    raise ValueError("A monitor can only emit its own events.")
                digest = sha256(f"{namespace}\0{key}".encode()).hexdigest()
                event = StoredEvent(
                    event_id=f"{definition.id}:{digest}", timestamp=now, data=data
                )
                _pass_on(db, event, "web-monitors", forwarded=forwarded)
                sent += 1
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
                        (row[3],),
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

    def recent(
        self,
        *,
        now: datetime,
        limit: int,
        before: int | None = None,
        feeds: Sequence[str] | None = None,
        event_id: str | None = None,
    ) -> list[tuple[int, str | None, StoredEvent]]:
        """Events from every feed, or the feeds with these IDs, newest first. Each has
        its position and the ID of its feed."""
        if feeds is not None and not feeds:
            return []
        where, values = "", []
        for test, value in (
            ("seq<?", before),
            ("event_id=?", event_id),
        ):
            if value is not None:
                where += f" AND {test}"
                values.append(value)
        if feeds:
            where += f" AND feeds.id IN ({','.join('?' * len(feeds))})"
            values += feeds
        with self._transaction() as db:
            rows = db.execute(
                f"""SELECT seq,feeds.id,entries.body FROM entries
                LEFT JOIN feeds ON feeds.name=entries.feed
                WHERE (expires IS NULL OR expires>?)
                {where} ORDER BY seq DESC LIMIT ?""",
                (now.timestamp(), *values, limit),
            ).fetchall()
        return [
            (seq, feed, StoredEvent.model_validate_json(body))
            for seq, feed, body in rows
        ]

    def waiting(self) -> bool:
        """Whether clocks or monitors have events that FastMCP hasn't been given."""
        with self._transaction() as db:
            return db.execute("SELECT 1 FROM outgoing LIMIT 1").fetchone() is not None

    def take(self) -> list[Outgoing]:
        """Remove those events and return them, oldest first."""
        if not self.waiting():
            return []
        with self._transaction(write=True) as db:
            rows = db.execute(
                "SELECT amenity,body,forwarded FROM outgoing ORDER BY seq"
            ).fetchall()
            db.execute("DELETE FROM outgoing")
        return [
            Outgoing(plugin, StoredEvent.model_validate_json(body), bool(forwarded))
            for plugin, body, forwarded in rows
        ]

    def delete_event(
        self, name: str, event_id: str, *, expected_id: str | None = None
    ) -> bool:
        with self._transaction(write=True) as db:
            return _delete_event(db, name, event_id, expected_id)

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
                """SELECT seq,entries.body,forwarded,grouping FROM entries
                LEFT JOIN feeds ON feeds.name=entries.feed WHERE seq>?
                AND (expires IS NULL OR expires>?) ORDER BY seq LIMIT ?""",
                (start, now.timestamp(), count + 1),
            ).fetchall()
        entries = []
        previous = start
        for seq, body, forwarded, group in rows[:count]:
            truncated |= seq != previous + 1
            previous = seq
            try:
                item = StoredEvent.model_validate_json(body)
            except ValueError:
                logger.error("Skipping unreadable event at position %s", seq)
                truncated = True
                continue
            event = LogEvent(
                event_id=item.event_id,
                timestamp=item.timestamp,
                data={"group": group, **item.data.model_dump(mode="json")},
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
        outgoing_sequence="INTEGER PRIMARY KEY AUTOINCREMENT",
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
                    db.execute("SELECT title FROM feeds LIMIT 0")
                    db.execute("SELECT seq FROM outgoing LIMIT 0")
                    (self.epoch,) = db.execute("SELECT epoch FROM broker").fetchone()
            except (sqlite3.Error, TypeError, ValueError):
                raise ValueError(
                    "Start Croncierge first and check CRONCIERGE_DB."
                ) from None
            return
        super().__init__(path)
        with self._transaction(write=True) as db:
            columns = {row[1] for row in db.execute("PRAGMA table_info(feeds)")}
            for column in ("title", "grouping"):
                if column not in columns:
                    db.execute(f"ALTER TABLE feeds ADD COLUMN {column} TEXT")
            _name_feeds(db)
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
