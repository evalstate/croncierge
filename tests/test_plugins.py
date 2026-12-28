"""Plugins built the way a developer would, with only the public API."""

import asyncio
import os
from datetime import UTC, datetime, timedelta

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import (
    EventsClientExtension,
    list_events,
    poll_events_mcp,
)
from mcp.shared.exceptions import MCPError
from pydantic import BaseModel, Field
from support import build_server, skip_ahead
from test_postgres import dsn  # noqa: F401

from croncierge import (
    Addressed,
    Clocks,
    CodeMonitors,
    Croncierge,
    Plugin,
    Sender,
    SQLiteStore,
)
from croncierge._builtin import default_plugins
from croncierge.plugins import _run_timer
from croncierge.postgres import PostgresStore


class Note(BaseModel):
    key: str
    book: str
    text: str
    pinned: bool = False
    author: str | None = Field(default=None, exclude_if=lambda v: v is None)


class Saved(Addressed):
    """Someone saved a note."""

    book: str
    text: str


class Due(BaseModel):
    """A note is due."""

    text: str


def notebook():
    """A small plugin that uses every part of the API."""
    notes = Plugin(
        "notes", instructions="Use save_note to keep a note.", follow="books"
    )
    notes.event("note.saved")(Saved)
    notes.event("note.due")(Due)

    @notes.filter
    def about(event, word: str | None = None):
        return None if word is None or word in event.payload["text"] else False

    @notes.timer
    def remind(tx, key):
        note = tx.get(Note, key)
        if note.text == "broken":
            tx.put(key, note.model_copy(update={"pinned": True}))
            raise RuntimeError("handler failed")
        tx.emit(note.book, Due(text=note.text))

    @notes.tool
    def save_note(
        book: str,
        key: str,
        text: str,
        from_: Sender,
        to: list[str] | None = None,
        due_in: float | None = None,
        keep: float | None = None,
        fail: bool = False,
    ) -> Note:
        with notes.transaction() as tx:
            note = Note(key=key, book=book, text=text)
            tx.put(key, note, keep=timedelta(seconds=keep) if keep else None)
            tx.emit(book, Saved(from_=from_, to=to, book=book, text=text))
            if due_in is not None:
                tx.set_timer(remind, key, tx.now + timedelta(seconds=due_in))
            if fail:
                raise ValueError("changed my mind")
            return note

    @notes.tool
    def forget_reminder(key: str) -> bool:
        with notes.transaction() as tx:
            return tx.cancel_timer(remind, key)

    @notes.tool
    def delete_book(book: str) -> bool:
        return notes.delete(book)

    @notes.tool
    def notes_in(book: str) -> list[Note]:
        with notes.transaction(write=False) as tx:
            return tx.find(Note, book=book)

    @notes.on_delete
    def forget(tx, book):
        for note in tx.find(Note, book=book):
            tx.delete(Note, note.key)
            tx.cancel_timer(remind, note.key)

    return notes


@pytest.fixture(params=["sqlite", "postgres"])
def store(request, tmp_path):
    """Open the same database again on every call."""
    if request.param == "sqlite":
        return lambda: SQLiteStore(tmp_path / "broker.db")
    if not os.getenv("CRONCIERGE_TEST_POSTGRES"):
        pytest.skip("Set CRONCIERGE_TEST_POSTGRES for PostgreSQL integration tests.")
    address = request.getfixturevalue("dsn")
    return lambda: PostgresStore(address)


def connect(store, *plugins, **options):
    server = build_server(
        store=store(),
        monitors=False,
        scheduler="local",
        **options,
    )
    for plugin in plugins:
        server.add_plugin(plugin)
    return Client(server, extensions=[EventsClientExtension()])


async def call(client, tool, **arguments):
    arguments = {name.rstrip("_"): value for name, value in arguments.items()}
    content = (await client.call_tool(tool, arguments)).structured_content
    return content["result"] if content.keys() == {"result"} else content


async def sent(client, feed):
    history = await call(client, "list_events", plugin="notes", name=feed)
    return [event["data"]["type"] for event in history["events"]]


async def until(check, expected):
    async with asyncio.timeout(5):
        while (found := await check()) != expected:
            await asyncio.sleep(0.02)
    return found


async def test_a_removed_plugin_leaves_nothing_in_the_monitor_list(store):
    async with connect(store, notebook()) as client:
        await call(client, "save_note", book="main", key="a", text="x", from_="me")
    monitors = CodeMonitors(types=["pypi"])
    async with connect(store, monitors) as client:
        assert await call(client, "list_code_monitors") == []
        with pytest.raises(ToolError, match="No monitor is named 'main'"):
            await call(client, "get_code_monitor", name="main")
        assert await call(client, "delete_code_monitor", name="main") is False
    # Its data is still there if the plugin comes back.
    async with connect(store, notebook()) as client:
        assert await sent(client, "main") == ["note.saved"]


async def test_tools_events_and_instructions_reach_agents(store):
    async with connect(store, notebook(), Plugin("quiet")) as client:
        assert "Use save_note to keep a note." in client.transport.server.instructions
        assert "save_note" in {tool.name for tool in await client.list_tools()}
        offered = {event.name: event for event in await list_events(client)}
        assert "quiet" not in offered
        schema = offered["notes"].input_schema
        assert set(schema["properties"]) == {"agent", "books", "word", "types", "all"}
        assert schema["required"] == ["agent"]
        assert "- note.saved: Someone saved a note." in (
            offered["notes"].description or ""
        )


@pytest.mark.parametrize(
    ("arguments", "expected"),
    [
        ({"agent": "ann"}, ["To ann"]),
        ({"agent": "ann", "books": ["work"]}, ["To ann", "Open", "Due"]),
        ({"agent": "ann", "books": ["work"], "word": "Op"}, ["To ann", "Open"]),
        ({"agent": "ann", "books": ["work"], "types": ["note.due"]}, ["Due"]),
        ({"agent": "ann", "books": ["home"]}, ["To ann", "Home"]),
        ({"agent": "ann", "all": True}, ["To ann", "To bob", "Open", "Due", "Home"]),
        ({"agent": "bob"}, ["To bob"]),
        ({"agent": "eve", "all": True}, ["Due"]),
    ],
)
async def test_one_subscription_covers_an_plugin(store, arguments, expected):
    notes = notebook()
    async with connect(store, notes) as client:
        start = await poll_events_mcp(client, "notes", arguments)
        # Events of other plugins with the same name stay out.
        await call(client, "post", channel="work", message="Hi", from_="eve")
        with notes.transaction() as tx:
            for book, text, to in (
                ("work", "To ann", ["ann"]),
                ("work", "To bob", ["bob"]),
                ("work", "Open", None),
            ):
                tx.emit(book, Saved(from_="eve", to=to, book=book, text=text))
            tx.emit("work", Due(text="Due"))
            last = tx.emit("home", Saved(from_="eve", book="home", text="Home"))
        batch = await poll_events_mcp(client, "notes", arguments, cursor=start.cursor)
        assert [e.data["payload"]["text"] for e in batch.events] == expected
        if expected[-1] == "Home":
            assert batch.events[-1].event_id == last.event_id
            assert batch.events[-1].data == {
                "name": "home",
                "type": "note.saved",
                "payload": {"from": "eve", "book": "home", "text": "Home"},
            }


async def test_an_error_undoes_records_events_and_timers(store):
    async with connect(store, notebook()) as client:
        with pytest.raises(ToolError, match="changed my mind"):
            await call(
                client,
                "save_note",
                book="work",
                key="a",
                text="No",
                from_="ann",
                due_in=60,
                fail=True,
            )
        assert await call(client, "notes_in", book="work") == []
        assert await call(client, "forget_reminder", key="a") is False
        assert client.transport.server._broker.store.list_feeds() == []


async def test_timers_fire_move_and_cancel(store, monkeypatch):
    async with connect(store, notebook()) as client:

        async def save(key, due_in):
            await call(
                client,
                "save_note",
                book=key,
                key=key,
                text=key,
                from_="ann",
                due_in=due_in,
            )

        await save("later", 60)
        await save("later", 3600)
        await save("cancelled", 60)
        assert await call(client, "forget_reminder", key="cancelled") is True
        skip_ahead(monkeypatch, timedelta(minutes=2))
        await save("soon", 0)
        await until(lambda: sent(client, "soon"), ["note.saved", "note.due"])
        assert await sent(client, "later") == ["note.saved", "note.saved"]
        assert await sent(client, "cancelled") == ["note.saved"]


async def test_a_failing_timer_is_undone_and_leaves_others_running(store, caplog):
    async with connect(store, notebook()) as client:
        for text, due_in in (("broken", 0.05), ("fine", 0.1)):
            await call(
                client,
                "save_note",
                book=text,
                key=text,
                text=text,
                from_="ann",
                due_in=due_in,
            )
        await until(lambda: sent(client, "fine"), ["note.saved", "note.due"])
        (note,) = await call(client, "notes_in", book="broken")
        assert note["pinned"] is False
        # It is still set, for another attempt in a minute.
        assert await call(client, "forget_reminder", key="broken") is True
    assert caplog.text.count("Timer notes.remind failed") == 1


async def test_records_expire(store, monkeypatch):
    class Later(datetime):
        @classmethod
        def now(cls, tz=None):
            return super().now(tz) + timedelta(minutes=2)

    async with connect(store, notebook()) as client:
        await call(
            client, "save_note", book="w", key="a", text="x", from_="ann", keep=60
        )
        assert len(await call(client, "notes_in", book="w")) == 1
        monkeypatch.setattr("croncierge.plugins.datetime", Later)
        assert await call(client, "notes_in", book="w") == []


async def test_turned_off_it_disappears_and_its_data_waits(store, monkeypatch):
    async with connect(store, notebook()) as client:
        await call(
            client, "save_note", book="w", key="a", text="x", from_="ann", due_in=60
        )
    skip_ahead(monkeypatch, timedelta(minutes=2))
    async with connect(store) as client:
        ticks = 0
        tick = client.transport.server._broker.store.tick

        def counted(now):
            nonlocal ticks
            ticks += 1
            return tick(now)

        client.transport.server._broker.store.tick = counted
        await asyncio.sleep(0.5)
        # An overdue timer nobody can run must not keep the server busy.
        assert ticks < 5
        assert "save_note" not in {tool.name for tool in await client.list_tools()}
        with pytest.raises(MCPError, match="Unknown event"):
            await poll_events_mcp(client, "notes", {"agent": "ann"})
    async with connect(store, notebook()) as client:
        await until(lambda: sent(client, "w"), ["note.saved", "note.due"])
        assert len(await call(client, "notes_in", book="w")) == 1


async def test_it_offers_only_its_own_tools_and_can_delete_a_name(store):
    async with connect(store, notebook()) as client:

        async def save():
            await call(
                client, "save_note", book="w", key="a", text="x", from_="a", due_in=60
            )

        await save()
        for tool in ("delete_channel", "delete_clock"):
            assert await call(client, tool, name="w") is False
        assert await sent(client, "w") == ["note.saved"]
        assert await call(client, "delete_book", book="w") is True
        assert await call(client, "delete_book", book="w") is False
        assert await call(client, "notes_in", book="w") == []
        assert await call(client, "forget_reminder", key="a") is False


def attached(store, plugin):
    server = build_server(store=store(), monitors=False, scheduler="local")
    server.add_plugin(plugin)
    return server


@pytest.mark.parametrize(
    "text", ['quo"te', r"\u0000 \\u0000", "é \U0001f600", "a%b?", ""]
)
def test_find_matches_exact_values(store, text):
    notes = Plugin("notes")
    attached(store, notes)
    with notes.transaction() as tx:
        tx.put("1", Note(key="1", book=text, text=text, pinned=True, author="ann"))
        tx.put("2", Note(key="2", book="other", text=text))
        assert [n.key for n in tx.find(Note, book=text)] == ["1"]
        assert [n.key for n in tx.find(Note, text=text)] == ["1", "2"]
        assert [n.key for n in tx.find(Note, text=text, pinned=False)] == ["2"]
        assert [n.key for n in tx.find(Note, author=None)] == ["2"]
        with pytest.raises(ValueError, match="no field 'bok'"):
            tx.find(Note, bok="x")


def test_recent_pages_by_last_save(store):
    notes = Plugin("notes")
    attached(store, notes)

    def save(key, book="w"):
        with notes.transaction() as tx:
            tx.put(key, Note(key=key, book=book, text=""))

    def read(**options):
        with notes.transaction(write=False) as tx:
            page = tx.recent(Note, limit=2, **options)
            return [note.key for note in page.records], page

    assert read()[1].newest == "0"
    for key in ("a", "b", "c", "a"):
        save(key)
    save("d", book="other")
    keys, first = read(book="w")
    assert keys == ["a", "c"]
    keys, last = read(book="w", before=first.older)
    assert (keys, last.older) == (["b"], None)
    keys, unchanged = read(book="w", after=first.newest)
    assert (keys, unchanged.newest) == ([], first.newest)
    save("b")
    assert read(book="w", after=first.newest)[0] == ["b"]
    with notes.transaction(write=False) as tx:
        # The order of creation stays the same.
        assert [note.key for note in tx.find(Note, book="w")] == ["a", "b", "c"]
        assert (tx.count(Note), tx.count(Note, book="w")) == (4, 3)
        with pytest.raises(ValueError, match="cursor"):
            tx.recent(Note, before="x")


def test_records_and_events_can_be_deleted_together(store):
    notes = Plugin("notes")
    notes.event("note.saved")(Saved)
    server = attached(store, notes)
    with notes.transaction() as tx:
        tx.put("a", Note(key="a", book="w", text=""))
        event = tx.emit("w", Saved(book="w", text=""))
    with notes.transaction() as tx:
        assert tx.delete(Note, "a") is True
        assert tx.delete_event("w", event.event_id) is True
        assert tx.delete_event("w", event.event_id) is False
    history = server._broker.store.history("w", now=datetime.now(UTC))
    assert history.events == []


def test_mistakes_have_clear_errors(tmp_path):
    def store():
        return SQLiteStore(tmp_path / "broker.db")

    notes = Plugin("notes")
    with pytest.raises(RuntimeError, match="Add 'notes'"), notes.transaction():
        pass
    with pytest.raises(TypeError, match="plain def"):

        @notes.timer  # ty: ignore[invalid-argument-type]
        async def later(tx, key): ...

    server = attached(store, notes)
    with pytest.raises(RuntimeError, match="before adding"):
        notes.event("note.saved")(Saved)
    with pytest.raises(ValueError, match="Duplicate"):
        server.add_plugin(Plugin("notes"))
    with pytest.raises(ValueError, match="Duplicate or reserved"):
        server.add_plugin(Plugin("channel"))
    with pytest.raises(ValueError, match="plain word"):
        Plugin("clash", follow="agent")
    with notes.transaction() as tx:
        with pytest.raises(ValueError, match="Declare Saved"):
            tx.emit("w", Saved(book="w", text=""))
        with pytest.raises(ValueError, match="Declare save"):

            def save(tx, key): ...

            tx.set_timer(save, "a", tx.now)
        with (
            pytest.raises(RuntimeError, match="already open"),
            notes.transaction(),
        ):
            pass
    with (
        notes.transaction(write=False) as tx,
        pytest.raises(RuntimeError, match="only reads"),
    ):
        tx.put("a", Note(key="a", book="w", text=""))
    with notes.transaction() as tx, pytest.raises(ValueError, match="NUL"):
        tx.put("a", Note(key="a", book="w", text="\\\x00"))
    with pytest.raises(ValueError, match="retention"):
        Plugin("notes", retention="forever")


def test_one_plugin_can_use_another_in_the_same_transaction(store):
    class Shelf(Plugin):
        def keep(self, key, *, fail=False):
            with self.transaction() as tx:
                tx.put(key, Note(key=key, book="w", text=""))
                if fail:
                    raise ValueError("full")

        def keys(self):
            with self.transaction(write=False) as tx:
                return [note.key for note in tx.find(Note)]

    shelf, notes = Shelf("shelf"), Plugin("notes")
    with pytest.raises(RuntimeError, match="Add 'notes'"):
        notes.get_plugin(Shelf)
    server = build_server(store=store(), monitors=False, scheduler="local")
    server.add_plugin(notes)
    with pytest.raises(ValueError, match="no Shelf plugin"):
        notes.get_plugin(Shelf)
    server.add_plugin(shelf)
    assert notes.get_plugin(Shelf) is shelf

    with notes.transaction() as tx:
        shelf.keep("a")
        # An error in the other plugin undoes its part, and this one can go on.
        with pytest.raises(ValueError, match="full"):
            shelf.keep("b", fail=True)
        tx.put("c", Note(key="c", book="w", text=""))
        assert shelf.keys() == ["a"]
    with pytest.raises(LookupError), notes.transaction():
        shelf.keep("d")
        raise LookupError
    assert shelf.keys() == ["a"]
    with (
        notes.transaction(write=False) as tx,
        pytest.raises(RuntimeError, match="only reads"),
    ):
        shelf.keep("e")
    with notes.transaction() as tx:
        assert tx.get(Note, "c") and not tx.get(Note, "a")


def test_naive_timer_is_rejected(tmp_path):
    notes = Plugin("notes")

    @notes.timer
    def remind(tx, key): ...

    attached(lambda: SQLiteStore(tmp_path / "broker.db"), notes)
    with (
        notes.transaction() as tx,
        pytest.raises(ValueError, match="timezone"),
    ):
        tx.set_timer(remind, "a", datetime(2027, 1, 1))


async def test_a_renewal_wins_over_a_timer_that_was_already_selected(tmp_path):
    fired = []
    notes = Plugin("notes")

    @notes.timer
    def remind(tx, key):
        fired.append(key)

    server = attached(lambda: SQLiteStore(tmp_path / "broker.db"), notes)
    now = datetime.now(UTC)
    with notes.transaction() as tx:
        tx.set_timer(remind, "a", now + timedelta(minutes=5))
    _run_timer(server._broker.store, notes, "remind", "a", now.timestamp())
    assert fired == []


def test_the_list_says_exactly_what_is_on(tmp_path):
    def names(**options):
        store = SQLiteStore(tmp_path / "broker.db")
        server = Croncierge(store=store, scheduler="local", **options)
        return set(server._broker.plugins)

    assert names() == default_plugins().keys()
    assert names(plugins=[]) == set()
    assert names(plugins=[Clocks(), notebook()]) == {"clocks", "notes"}
    with pytest.raises(ValueError, match="Duplicate"):
        names(plugins=[Clocks(), Clocks()])
