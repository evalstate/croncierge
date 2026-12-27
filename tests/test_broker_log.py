"""Exercise the SQLite broker log through real in-memory MCP events."""

import asyncio
from contextlib import aclosing
from datetime import UTC, datetime, timedelta

from fastmcp import Client, FastMCP
from fastmcp_events import EventsClientExtension, poll_events_mcp, subscribe_events

from croncierge import Messages
from croncierge.definitions import Definition
from croncierge.events import AmenityEvents
from croncierge.log import BrokerLog
from croncierge.messages import MESSAGE_EVENT
from croncierge.sqlite import SQLiteStore

ALL = {"agent": "listener", "all": True}


def connect(store):
    server = FastMCP("Broker log tests")
    log = BrokerLog(store)
    events = AmenityEvents(log=log)
    events.offer(Messages())
    server.add_extension(events)
    return Client(server, extensions=[EventsClientExtension()]), log


def channel(store, name, *, now, retention=None):
    definition = Definition.create(name, retention=retention, now=now)
    return store.create(definition)


async def test_native_push_wakes_after_commit_and_notify(tmp_path, monkeypatch):
    store = SQLiteStore(tmp_path / "broker.db")
    now = datetime.now(UTC)
    channel(store, "updates", now=now)
    client, log = connect(store)
    waiting = asyncio.Event()
    awakened = asyncio.Event()
    original_wait = log.wait

    async def observe_wait(name, cursor, timeout):
        waiting.set()
        arrived = await original_wait(name, cursor, timeout)
        if arrived:
            awakened.set()
        return arrived

    monkeypatch.setattr(log, "wait", observe_wait)

    async with client, asyncio.timeout(5):
        subscription = subscribe_events(
            client,
            "messages",
            {"agent": "listener", "channels": ["updates"]},
            delivery="push",
        )
        async with (
            aclosing(aiter(subscription)) as stream,
            asyncio.TaskGroup() as tasks,
        ):
            incoming = tasks.create_task(anext(stream))
            await waiting.wait()
            assert not incoming.done()

            committed = store.publish("updates", "ready", now=now)
            log.notify()
            event = await incoming

    assert awakened.is_set()
    assert event.event_id == committed.event_id
    assert event.data == {
        "name": "updates",
        "type": MESSAGE_EVENT,
        "payload": {
            "thread": committed.event_id,
            "message": "ready",
            "context": {},
        },
    }


async def test_poll_resumes_after_reopen_across_deleted_and_expired_entries(tmp_path):
    path = tmp_path / "broker.db"
    store = SQLiteStore(path)
    now = datetime.now(UTC)
    channel(store, "reviews", now=now)
    channel(store, "short-lived", retention="1s", now=now)
    channel(store, "updates", now=now)

    store.publish("updates", "before subscription", now=now)
    first_client, _ = connect(store)
    async with first_client:
        start = await poll_events_mcp(first_client, "messages", ALL)
    assert not start.events and start.cursor is not None

    deleted = store.publish("reviews", "deleted", now=now)
    assert store.delete_event("reviews", deleted.event_id)
    store.publish("short-lived", "expired", now=now - timedelta(days=1))
    wanted = [
        store.publish("updates", message, now=now).event_id
        for message in ("first", "second", "third")
    ]

    second_client, _ = connect(SQLiteStore(path))
    received = []
    cursor = start.cursor
    async with second_client:
        fresh = await poll_events_mcp(second_client, "messages", ALL)
        assert not fresh.events and fresh.cursor != start.cursor
        for _ in wanted:
            page = await poll_events_mcp(
                second_client, "messages", ALL, cursor=cursor, max_events=1
            )
            assert len(page.events) == 1
            received.append(page.events[0].event_id)
            if cursor == start.cursor:
                assert page.truncated
            cursor = page.cursor
        tail = await poll_events_mcp(second_client, "messages", ALL, cursor=cursor)
        assert not tail.events and tail.cursor == fresh.cursor
    assert received == wanted
