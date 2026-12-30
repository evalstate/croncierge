"""Build a service that Croncierge offers to agents, from tools to timers."""

from __future__ import annotations

import inspect
import logging
import re
from collections.abc import Callable, Generator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, ClassVar, Generic, TypeVar
from uuid import uuid4

from fastmcp.server.providers import LocalProvider
from pydantic import BaseModel, TypeAdapter
from pydantic_core import to_json

from . import _env
from ._apps import MIME_TYPE, build_page
from .definitions import (
    DEFAULT_RETENTION,
    RESERVED,
    Definition,
    MonitorType,
    Producer,
)
from .events import Addressed, Event, Filter
from .models import Topic
from .monitors import _FORWARDED, Channel, Clock, NamedEvent
from .sqlite import (
    SQLStore,
    _append,
    _definitions,
    _delete,
    _key,
    _named,
    _pass_on,
    _refusal,
    _save,
    _valid_number,
)
from .sqlite import Transaction as Connection
from .storage import StoredEvent

if TYPE_CHECKING:
    from .broker import Broker

logger = logging.getLogger(__name__)
Record = TypeVar("Record", bound=BaseModel)
Handler = TypeVar("Handler", bound=Callable[["Transaction", str], None])
DeleteHandler = TypeVar("DeleteHandler", bound=Callable[["Transaction", str], None])
Other = TypeVar("Other", bound="Plugin")
FilterHandler = TypeVar("FilterHandler", bound=Filter)

RETRY = timedelta(minutes=1)
# An escaped NUL in JSON, as opposed to an escaped backslash before u0000.
_NUL = re.compile(r"(?<!\\)(?:\\\\)*\\u0000")
_open: ContextVar[Transaction | None] = ContextVar(
    "croncierge_transaction", default=None
)


@dataclass(frozen=True)
class Page(Generic[Record]):
    """Saved records, the last saved first."""

    records: list[Record]
    newest: str
    older: str | None


class Transaction:
    """Everything done here is saved together, or not at all if an error is raised."""

    def __init__(
        self, plugin: Plugin, db: Connection, now: datetime, *, write: bool
    ) -> None:
        self.now = now
        self._plugin = plugin
        self._db = db
        self._write = write

    def _writable(self) -> Connection:
        if not self._write:
            raise RuntimeError("This transaction only reads. Leave out write=False.")
        return self._db

    def get(self, model: type[Record], key: str) -> Record | None:
        """Read one saved record. None if it's absent or has expired."""
        row = self._db.execute(
            """SELECT body FROM amenity_records WHERE amenity=? AND kind=? AND key=?
            AND (expires IS NULL OR expires>?)""",
            (self._plugin.name, model.__name__, key, self.now.timestamp()),
        ).fetchone()
        return _load(model, row[0]) if row else None

    def _select(
        self, model: type[BaseModel], fields: dict[str, Any]
    ) -> tuple[str, tuple[Any, ...]]:
        """Match current records of one class by the values of their fields."""
        if unknown := fields.keys() - model.model_fields.keys():
            raise ValueError(f"{model.__name__} has no field {min(unknown)!r}.")
        matches = f" AND {self._plugin._store._field_equals}" * len(fields)
        values = [
            v for k, value in fields.items() for v in (k, to_json(value).decode())
        ]
        return (
            f"""FROM amenity_records WHERE amenity=? AND kind=?
            AND (expires IS NULL OR expires>?){matches}""",
            (self._plugin.name, model.__name__, self.now.timestamp(), *values),
        )

    def find(self, model: type[Record], **fields: Any) -> list[Record]:
        """Read every saved record whose fields equal these values, oldest first."""
        where, params = self._select(model, fields)
        rows = self._db.execute(f"SELECT body {where} ORDER BY created", params)
        return [_load(model, body) for (body,) in rows.fetchall()]

    def count(self, model: type[BaseModel], **fields: Any) -> int:
        """Count the records that find would return, without loading them."""
        where, params = self._select(model, fields)
        return self._db.execute(f"SELECT COUNT(*) {where}", params).fetchone()[0]

    def recent(
        self,
        model: type[Record],
        *,
        limit: int = 50,
        before: str | None = None,
        after: str | None = None,
        **fields: Any,
    ) -> Page[Record]:
        """Read one page of records, the last saved first. Saving a record again moves it
        to the top. Pass a page's older as before to go back, or its newest as after to
        see only what was saved since."""
        where, params = self._select(model, fields)
        start, end = _position(after), _position(before)
        if start is not None:
            where, params = f"{where} AND seq>?", (*params, start)
        if end is not None:
            where, params = f"{where} AND seq<?", (*params, end)
        rows = self._db.execute(
            f"SELECT seq,body {where} ORDER BY seq DESC LIMIT ?", (*params, limit + 1)
        ).fetchall()
        return Page(
            records=[_load(model, body) for _, body in rows[:limit]],
            newest=str(rows[0][0] if rows else start or 0),
            older=str(rows[limit - 1][0]) if len(rows) > limit else None,
        )

    def put(
        self, key: str, record: BaseModel, *, keep: timedelta | None = None
    ) -> None:
        """Save a record under its class and this key, replacing any earlier one. It
        stays until deleted, or for as long as keep."""
        db = self._writable()
        body = record.model_dump_json(by_alias=False)
        if _NUL.search(body):
            raise ValueError("Remove the NUL character. PostgreSQL can't search it.")
        kind = type(record).__name__
        saved = db.execute(
            """SELECT created FROM amenity_records
            WHERE amenity=? AND kind=? AND key=?""",
            (self._plugin.name, kind, key),
        ).fetchone()
        # A new row gets the next position, which is what recent sorts by.
        self.delete(type(record), key)
        db.execute(
            """INSERT INTO amenity_records(amenity,kind,key,body,expires,created)
            VALUES(?,?,?,?,?,?)""",
            (
                self._plugin.name,
                kind,
                key,
                body,
                (self.now + keep).timestamp() if keep is not None else None,
                saved[0] if saved else None,
            ),
        )
        if not saved:
            db.execute(
                """UPDATE amenity_records SET created=seq
                WHERE amenity=? AND kind=? AND key=?""",
                (self._plugin.name, kind, key),
            )

    def delete(self, model: type[BaseModel], key: str) -> bool:
        """Delete one saved record. False if absent."""
        result = self._writable().execute(
            "DELETE FROM amenity_records WHERE amenity=? AND kind=? AND key=?",
            (self._plugin.name, model.__name__, key),
        )
        return result.rowcount == 1

    def names(self) -> list[str]:
        """Every name that this plugin has emitted an event under."""
        accepted = filter(self._plugin._accepts, _definitions(self._db))
        return list(dict.fromkeys(feed.name for feed in accepted))

    def _saved(self, name: str) -> Definition | None:
        """What this plugin keeps under a name. Others can use the name too."""
        return next(filter(self._plugin._accepts, _named(self._db, name)), None)

    def retention(self, name: str) -> timedelta | None:
        """How long events under a name are kept. None for an old one that never expires."""
        found = self._saved(name)
        if found is None:
            raise ValueError(f"Nothing in {self._plugin.name} is named {name!r}.")
        return found.lifetime

    def event(self, event_id: str) -> StoredEvent | None:
        """Read one event by its ID. None if it's absent or has expired."""
        row = self._db.execute(
            """SELECT body FROM entries WHERE event_id=?
            AND (expires IS NULL OR expires>?)""",
            (event_id, self.now.timestamp()),
        ).fetchone()
        return StoredEvent.model_validate_json(row[0]) if row else None

    def emit(
        self, name: str, event: BaseModel, *, event_id: str | None = None
    ) -> StoredEvent:
        """Send an event under a name, which is what agents list when they subscribe.
        Any name works. Choose a unique event_id when the event or a record has to
        contain it. If the plugin's retention is None, the event goes to FastMCP as soon
        as this transaction is saved, and Croncierge keeps no copy."""
        db, plugin = self._writable(), self._plugin
        data = plugin._wrap(name, event)
        definition = self._saved(name)
        if definition is None:
            definition = Definition(
                name=name,
                type=plugin._feed_type,
                config={},
                retention=plugin.retention or DEFAULT_RETENTION,
            )
            _save(db, definition, new=True, group=plugin._feed_type)
        if definition.paused or definition.completed_at:
            raise ValueError(_refusal(definition))
        item = StoredEvent(
            event_id=event_id or uuid4().hex,
            timestamp=self.now,
            data=data,
        )
        if plugin.retention is None:
            _pass_on(db, item, plugin.name)
        elif not _append(db, item, _key(db, definition)):
            raise ValueError(f"An event with the ID {item.event_id!r} already exists.")
        return item

    def delete_event(self, name: str, event_id: str) -> bool:
        """Remove an event from the history of a name. False if absent. Agents may have
        received it."""
        found = self._saved(name)
        if found is None:
            raise ValueError(f"Nothing in {self._plugin.name} is named {name!r}.")
        result = self._writable().execute(
            "DELETE FROM entries WHERE feed=? AND event_id=?",
            (_key(self._db, found), event_id),
        )
        return result.rowcount == 1

    def set_timer(
        self, handler: Callable[[Transaction, str], None], key: str, at: datetime
    ) -> None:
        """Call a timer handler with this key at a time. Setting it again moves it."""
        if at.tzinfo is None:
            raise ValueError(
                "Set a timer with a timezone, such as tx.now plus a delay."
            )
        name = self._plugin._timer_name(handler)
        self._writable().execute(
            """INSERT INTO amenity_timers(amenity,handler,key,due) VALUES(?,?,?,?)
            ON CONFLICT(amenity,handler,key) DO UPDATE SET due=excluded.due""",
            (self._plugin.name, name, key, at.timestamp()),
        )

    def cancel_timer(
        self, handler: Callable[[Transaction, str], None], key: str
    ) -> bool:
        """Cancel a timer. False if it isn't set."""
        result = self._writable().execute(
            "DELETE FROM amenity_timers WHERE amenity=? AND handler=? AND key=?",
            (self._plugin.name, self._plugin._timer_name(handler), key),
        )
        return result.rowcount == 1


class Plugin(LocalProvider):
    """A service Croncierge offers to agents, such as a task board.

    Define its tools as on any FastMCP server, then add the events it sends, the data
    it saves, and the timers it needs.
    """

    _keeps_records: ClassVar[bool] = True
    # What agents can create in a built-in plugin, by the type it's saved under.
    _models: Mapping[str, type[BaseModel]] = MappingProxyType({})
    _types: Mapping[str, MonitorType[Any]] = MappingProxyType({})
    # What the operator put in it in Python.
    _declared: tuple[Producer | Channel | Clock, ...] = ()

    def __init__(
        self,
        name: str,
        *,
        instructions: str = "",
        retention: str | None = DEFAULT_RETENTION,
        follow: str = "names",
        env: str | Sequence[str] = (),
    ) -> None:
        """
        Args:
            name: Identifies saved data. Changing it leaves the data behind. Agents
                subscribe to this name.
            instructions: Tells agents when to use this, in the server's instructions.
            retention: How long to keep events, such as 24h or 30d. None keeps none of
                them. FastMCP then holds each one just long enough to deliver it.
            follow: What a subscription calls the list of names to hear about, such as
                boards.
            env: Environment variables it reads, such as an API key. The server names
                any that is missing when it starts.
        """
        super().__init__()
        self.name = TypeAdapter(Topic).validate_python(name)
        self.instructions = instructions
        # Reject a bad retention period here, before an agent sends an event.
        if retention is not None:
            Definition(name="check", type=name, config={}, retention=retention)
        self.retention = retention
        if not follow.isidentifier() or follow in ("agent", "types", "all"):
            raise ValueError("Use a plain word for follow, such as boards.")
        self.follow = follow
        self.env = _env.names(env)
        self._filter: Filter | None = None
        self._feed_type = getattr(type(self), "_feed_type", self.name)
        self.events: dict[str, type[BaseModel]] = {}
        self._names: dict[type[BaseModel], str] = {}
        self._timers: dict[str, Callable[[Transaction, str], None]] = {}
        self._deleted: Callable[[Transaction, str], None] | None = None
        self._broker: Broker | None = None
        self._model: Any = None

    def event(self, name: str) -> Callable[[type[Record]], type[Record]]:
        """Declare an event type from a Pydantic model. Agents see the model's docstring
        and its fields. Subclass Addressed for events with a sender and recipients.
        Agents then subscribe with their own name."""
        TypeAdapter(Topic).validate_python(name)

        def register(model: type[Record]) -> type[Record]:
            if self._broker is not None:
                raise RuntimeError("Declare events before adding this to a server.")
            if name in self.events or model in self._names:
                raise ValueError(f"Declare {name!r} once, with its own model.")
            self.events[name] = model
            self._names[model] = name
            return model

        return register

    @property
    def sends_events(self) -> bool:
        """Whether agents can subscribe to this."""
        return bool(self.events)

    def filter(self, handler: FilterHandler) -> FilterHandler:
        """Add arguments to this plugin's subscriptions. The function takes an event and
        a keyword for each argument, with a default. It returns True to send the event,
        False to leave it out, or None to go by the names listed. It never sees events
        addressed to the subscriber, since those are always sent."""
        _plain(handler)
        self._filter = handler
        return handler

    def subscription(self, name: str, agent: str = "your-name") -> dict[str, Any]:
        """What an agent subscribes to, to hear about one of the names in this plugin."""
        arguments: dict[str, Any] = {self.follow: [name]}
        if any(issubclass(model, Addressed) for model in self.events.values()):
            arguments = {"agent": agent, **arguments}
        return {"name": self.name, "arguments": arguments}

    def _wrap(self, name: str, event: BaseModel) -> Event:
        kind = self._names.get(type(event))
        if kind is None:
            raise ValueError(
                f"Declare {type(event).__name__} with @{self.name}.event first."
            )
        return Event.wrap(name, NamedEvent(kind, event))

    async def send(self, name: str, event: BaseModel) -> StoredEvent:
        """Send an event outside a transaction, from a plugin whose retention is None.
        FastMCP holds it in this process just long enough to deliver it."""
        if self.retention is not None:
            raise ValueError(f"{self.name} saves its events. Use tx.emit instead.")
        data = self._wrap(name, event)
        sent = StoredEvent(event_id=uuid4().hex, timestamp=datetime.now(UTC), data=data)
        await self._give(sent)
        return sent

    async def _give(self, event: StoredEvent, *, forwarded: bool = False) -> None:
        """Hand an event to FastMCP, which serves it to every kind of subscription."""
        broker, model = self._broker, self._model
        if broker is None or model is None:
            raise RuntimeError(f"Add {self.name!r} to a Croncierge server first.")
        await broker.events.emit(
            model.model_validate(event.data.model_dump()),
            event_id=event.event_id,
            timestamp=event.timestamp,
            meta={_FORWARDED: True} if forwarded else None,
        )

    async def listening(self, event: StoredEvent) -> int:
        """Count the open streams and webhooks that want this event. Call it with what
        send returned, or what emit returned once the transaction is over. It leaves out clients that poll and streams
        to other server processes, and it doesn't say that anyone received the event."""
        broker, model = self._broker, self._model
        if broker is None or model is None:
            raise RuntimeError(f"Add {self.name!r} to a Croncierge server first.")
        found = await broker.events.connections.subscriptions(
            broker.events._webhooks, {self.name}
        )
        sent = model.model_validate(event.data.model_dump())
        return sum(
            each.event == self.name
            and each.delivery != "poll"
            and sent.for_subscription(**each.arguments) is not None
            for each in found
        )

    def page(self, title: str, *files: Path) -> dict[str, Any]:
        """Serve a page that a host draws in the conversation, from its HTML, CSS, and
        JavaScript files. Pass what this returns as meta to the tool that opens it. The
        page also gets Croncierge's styles and its functions for talking to the host."""
        uri = f"ui://{self.name}/{files[0].stem}.html"
        self.resource(
            uri, name=title, mime_type=MIME_TYPE, meta={"ui": {"prefersBorder": True}}
        )(lambda: build_page(title, files))
        return {"ui": {"resourceUri": uri}}

    def timer(self, handler: Handler) -> Handler:
        """Declare a function to call when a timer is due. Its name identifies saved
        timers. If it raises, its changes are undone and it runs again in a minute."""
        self._timers[_plain(handler)] = handler
        return handler

    def on_delete(self, handler: DeleteHandler) -> DeleteHandler:
        """Declare a function to call with a name when delete removes it. Use it to
        delete the records and timers that belong to that name."""
        _plain(handler)
        self._deleted = handler
        return handler

    def _accepts(self, feed: Definition) -> bool:
        return feed.type == self._feed_type

    @property
    def _store(self) -> SQLStore:
        if self._broker is None:
            raise RuntimeError(f"Add {self.name!r} to a Croncierge server first.")
        return self._broker.store

    def get_plugin(self, kind: type[Other]) -> Other:
        """Another plugin of the same server by its class, such as Messages, to call its
        methods. Raises ValueError if it's turned off."""
        if self._broker is None:
            raise RuntimeError(f"Add {self.name!r} to a Croncierge server first.")
        return self._broker.server.get_plugin(kind)

    @contextmanager
    def transaction(self, *, write: bool = True) -> Generator[Transaction, None, None]:
        """Read and change this plugin's data. Writers take turns, so what you read
        can't change before you save. Use it in a plain def, without waiting for
        anything else inside. Pass write=False to only read. Methods of another plugin
        that are called inside save their changes together with yours."""
        store = self._store
        if outer := _open.get():
            with self._join(outer, write=write) as tx:
                yield tx
            return
        with store._transaction(write=write) as db:
            tx = Transaction(self, db, datetime.now(UTC), write=write)
            token = _open.set(tx)
            try:
                yield tx
            finally:
                _open.reset(token)
        if write and self._broker is not None:
            self._broker.committed()

    @contextmanager
    def _join(
        self, outer: Transaction, *, write: bool
    ) -> Generator[Transaction, None, None]:
        """Use another plugin's transaction. An error undoes only what was done here."""
        if outer._plugin is self or outer._plugin._broker is not self._broker:
            raise RuntimeError("Use the transaction that is already open.")
        tx = Transaction(
            self, outer._writable() if write else outer._db, outer.now, write=write
        )
        if not write:
            yield tx
            return
        tx._db.execute("SAVEPOINT joined")
        try:
            yield tx
        except BaseException:
            tx._db.execute("ROLLBACK TO SAVEPOINT joined")
            raise
        finally:
            tx._db.execute("RELEASE SAVEPOINT joined")

    def _timer_name(self, handler: Callable[[Transaction, str], None]) -> str:
        name = _plain(handler)
        if self._timers.get(name) is not handler:
            raise ValueError(f"Declare {name} with @{self.name}.timer first.")
        return name

    def _attach(self, broker: Broker) -> None:
        if self._broker is not None and not self._broker.stopped:
            raise ValueError(f"{self.name!r} is attached to another server.")
        if self.name in {*broker.models, *broker.plugins, *RESERVED}:
            raise ValueError(f"Duplicate or reserved plugin name: {self.name}")
        broker.offer(self)
        self._model = broker.events.offer(self)
        if self.retention is None:
            broker.log.unsaved.add(self.name)
        if self._keeps_records:
            broker.store.group_feeds(self._feed_type)
        self._broker = broker
        broker.plugins[self.name] = self

    def delete(self, name: str) -> bool:
        """Delete everything under a name: its events, and what the on_delete function
        removes. False if there is nothing."""
        with self.transaction() as tx:
            found = tx._saved(name)
            deleted = found is not None and _delete(tx._db, name, found.id)
            if deleted and self._deleted:
                self._deleted(tx, name)
        return deleted


def _load(model: type[Record], body: str) -> Record:
    return model.model_validate_json(body, by_alias=False, by_name=True)


def _position(cursor: str | None) -> int | None:
    if cursor is None:
        return None
    if not _valid_number(cursor):
        raise ValueError("Use a cursor returned with an earlier page.")
    return int(cursor)


def _plain(handler: Callable[..., Any]) -> str:
    """Return the handler's name. A transaction can't stay open across an await."""
    if not inspect.isfunction(handler) or inspect.iscoroutinefunction(handler):
        raise TypeError("Use a plain def as a handler.")
    return handler.__name__


def run_timers(store: SQLStore, plugins: dict[str, Plugin]) -> datetime | None:
    """Call the handlers that are due. Return when the next one is.

    Skip timers of a plugin that is turned off. They run once it's back on.
    """
    if not plugins:
        return None
    names = tuple(plugins)
    on = f"amenity IN ({','.join('?' * len(names))})"
    now = datetime.now(UTC).timestamp()
    with store._transaction() as db:
        due = db.execute(
            f"""SELECT amenity,handler,key FROM amenity_timers WHERE {on} AND due<=?
            ORDER BY due,amenity,handler,key LIMIT 128""",
            (*names, now),
        ).fetchall()
    for name, handler, key in due:
        _run_timer(store, plugins[name], handler, key, now)
    with store._transaction() as db:
        (following,) = db.execute(
            f"SELECT MIN(due) FROM amenity_timers WHERE {on}", names
        ).fetchone()
    return datetime.fromtimestamp(following, UTC) if following is not None else None


def _run_timer(
    store: SQLStore, plugin: Plugin, name: str, key: str, now: float
) -> None:
    # A tool can move or cancel the timer after it was selected.
    current = "amenity=? AND handler=? AND key=? AND due<=?"
    timer = plugin.name, name, key, now
    try:
        with plugin.transaction() as tx:
            if not tx._db.execute(
                f"DELETE FROM amenity_timers WHERE {current}", timer
            ).rowcount:
                return
            plugin._timers[name](tx, key)
    except Exception:
        logger.exception("Timer %s.%s failed. Retrying.", plugin.name, name)
        with store._transaction(write=True) as db:
            db.execute(
                f"UPDATE amenity_timers SET due=? WHERE {current}",
                (now + RETRY.total_seconds(), *timer),
            )
