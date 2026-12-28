"""Checks that an external Dagster's workers run."""

import asyncio
import time
from contextlib import aclosing
from datetime import UTC, datetime, timedelta
from threading import Event
from types import MappingProxyType

import httpx2
import pytest
from fastmcp import Client
from fastmcp_events import EventsClientExtension, subscribe_events
from pydantic import BaseModel
from support import Message, build_server, due_polls, run_due

from croncierge import (
    Batch,
    CodeMonitors,
    Monitor,
    MonitorType,
    SQLiteStore,
)
from croncierge._producers import check, resolve, worker_store
from croncierge.definitions import Definition


async def wait_due(store, name, when=None):
    async with asyncio.timeout(5):
        while True:
            for feed, cursor in due_polls(store, when):
                if feed.name == name:
                    return cursor
            await asyncio.sleep(0.01)


class Options(BaseModel):
    text: str


async def test_dynamic_source_in_sensor_push_and_restart(tmp_path):
    path = tmp_path / "server.db"
    calls = []

    class Posts(Monitor):
        event_models = MappingProxyType({"found": Message})

        async def poll(self, cursor):
            calls.append(cursor)
            return Batch("1", {"one": Message(topic=self.name, message=self.name)})

    custom = MonitorType("posts", Options, lambda config: Posts(config.text))

    def build(feed):
        return resolve(feed, [custom], [])

    server = build_server(path, scheduler="dagster", types=[custom])
    store = SQLiteStore(path)
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        assert "tick_feeds" not in {tool.name for tool in await client.list_tools()}
        await client.call_tool(
            "create_posts_monitor",
            {"name": "articles", "text": "example"},
        )
        await wait_due(store, "articles")
        assert calls == []
        subscription = subscribe_events(
            client, "code-monitors", {"monitors": ["articles"]}, delivery="push"
        )
        async with aclosing(aiter(subscription)) as stream, asyncio.timeout(8):
            incoming = asyncio.create_task(anext(stream))
            while subscription.cursor is None:
                await asyncio.sleep(0.01)
            assert await run_due(store, build) == (1, 1)
            event = await incoming
        assert event.data["payload"]["message"] == "example"
        history = await server.list_events("code-monitors", "articles")
        assert history.events[0].event_id == event.event_id
        check = (await server.get_plugin(CodeMonitors).get_monitor("articles")).check
        assert check and check.status == "ok"
    restarted = build_server(path, scheduler="dagster", types=[custom])
    async with Client(restarted):
        assert await run_due(store, build) == (0, 0)
        assert calls == [None]
        assert await wait_due(store, "articles", time.time() + 61) == "1"
    async with Client(build_server(path, monitors=False)):
        assert not due_polls(store, time.time() + 61)


async def test_mixed_intervals_backoff_and_cadence_edit(tmp_path, monkeypatch):
    path = tmp_path / "broker.db"
    server = build_server(path, scheduler="dagster")
    store = SQLiteStore(path)
    calls = []

    async def read(self, cursor):
        calls.append(self.name)
        if self.name == "fastmcp-github":
            httpx2.Response(
                429,
                request=httpx2.Request("GET", "https://example.com"),
                headers={"Retry-After": "7200"},
            ).raise_for_status()
        return Batch("baseline")

    monkeypatch.setattr(Monitor, "read", read)
    async with Client(server):
        for name, package, every in [
            ("fastmcp-pypi", "fastmcp", "10m"),
            ("slow", "dagster", "3d"),
        ]:
            await server.get_plugin(CodeMonitors).create_monitor(
                name, type="pypi", config={"package": package, "every": every}
            )
        await server.get_plugin(CodeMonitors).create_monitor(
            "fastmcp-github",
            type="github",
            config={"repository": "PrefectHQ/fastmcp", "every": "30m"},
        )
        await wait_due(store, "fastmcp-github")
        assert await run_due(store) == (3, 2)
        assert sorted(calls) == ["fastmcp-github", "fastmcp-pypi", "slow"]
        check = (
            await server.get_plugin(CodeMonitors).get_monitor("fastmcp-github")
        ).check
        assert check and check.status == "retrying"
        assert await run_due(store) == (0, 0)

        def names(seconds):
            return {f.name for f, _ in due_polls(store, time.time() + seconds)}

        assert names(1801) == {"fastmcp-pypi"}
        assert names(7201) == {"fastmcp-pypi", "fastmcp-github"}
        assert names(3 * 86400 + 1) == {"fastmcp-pypi", "fastmcp-github", "slow"}
        await server.get_plugin(CodeMonitors).update_monitor(
            "slow", config={"every": "1m"}
        )
        assert await wait_due(store, "slow", time.time() + 61) == "baseline"
        await server.get_plugin(CodeMonitors).update_monitor(
            "fastmcp-pypi", paused=True
        )
        assert names(601) == {"slow"}
        await server.get_plugin(CodeMonitors).update_monitor(
            "fastmcp-pypi", paused=False
        )
        assert await wait_due(store, "fastmcp-pypi", time.time() + 601) == "baseline"
        await server.get_plugin(CodeMonitors).delete_monitor("slow")
        assert names(601) == {"fastmcp-pypi"}


async def test_pause_during_read_fences_worker(tmp_path):
    path = tmp_path / "broker.db"
    started, release = Event(), Event()

    class Source(Monitor):
        event_models = MappingProxyType({"found": Message})

        async def poll(self, cursor):
            started.set()
            await asyncio.to_thread(release.wait, 8)
            return Batch("stale", {"stale": Message(topic="test", message="ignore")})

    server = build_server(path, scheduler="dagster", items=[Source("test")])
    store = SQLiteStore(path)
    async with Client(server):
        await wait_due(store, "test")
        pending = asyncio.create_task(run_due(store, lambda _: Source("test")))
        try:
            assert await asyncio.to_thread(started.wait, 5)
            await server.get_plugin(CodeMonitors).update_monitor("test", paused=True)
        finally:
            release.set()
        assert await pending == (1, 0)
        assert not (await server.list_events("code-monitors", "test")).events
        assert store.position(store.get("test")) is None


async def test_bad_row_and_one_failed_commit_leave_other_checks_running(
    tmp_path, monkeypatch
):
    path = tmp_path / "broker.db"

    class Source(Monitor):
        event_models = MappingProxyType({"found": Message})

        async def poll(self, cursor):
            await asyncio.sleep(0 if self.name == "broken" else 0.03)
            return Batch("new")

    sources = [Source(name) for name in ("broken", "badrow", "good")]
    server = build_server(path, scheduler="dagster", items=sources)
    store = SQLiteStore(path)
    async with Client(server):
        await wait_due(store, "good")
    with store._transaction(write=True) as db:
        db.execute("UPDATE feeds SET body='invalid' WHERE name='badrow'")
    original = SQLiteStore.record

    def record(self, definition, *args, **kwargs):
        if definition.name == "broken":
            raise OSError("isolated write failure")
        return original(self, definition, *args, **kwargs)

    monkeypatch.setattr(SQLiteStore, "record", record)
    sources_by_name = {source.name: source for source in sources}
    assert await run_due(store, lambda feed: sources_by_name[feed.name]) == (2, 1)
    assert store.position(store.get("good")) == "new"
    assert store.position(store.get("broken")) is None


def test_code_location_requires_explicit_broker_database(tmp_path, monkeypatch):
    monkeypatch.delenv("CRONCIERGE_DB", raising=False)
    with pytest.raises(ValueError, match="absolute"):
        worker_store()
    other = tmp_path / "other.db"
    monkeypatch.setenv("CRONCIERGE_DB", str(other))
    with pytest.raises(ValueError, match="Start Croncierge"):
        worker_store()
    assert not other.exists()
    other.touch()
    with pytest.raises(ValueError, match="Start Croncierge"):
        worker_store()
    assert not other.read_bytes()


async def test_disabled_sources_are_revoked_before_serving(tmp_path, monkeypatch):
    path = tmp_path / "broker.db"
    calls = []

    async def read(self, cursor):
        calls.append(self.name)

    monkeypatch.setattr(Monitor, "read", read)
    store = SQLiteStore(path)
    from croncierge import public_monitor

    original = build_server(
        path, scheduler="dagster", items=[public_monitor("statuspage/github")]
    )
    async with Client(original):
        await original.get_plugin(CodeMonitors).create_monitor(
            "saved", type="pypi", config={"package": "demo"}
        )
        await wait_due(store, "saved")
        await wait_due(store, "statuspage/github")
    assert len(due_polls(store, time.time())) == 2
    server = build_server(path, scheduler="dagster", monitors=False)
    async with Client(server):
        assert not due_polls(store, time.time())
        assert await run_due(store) == (0, 0)
        assert not calls


async def test_sensor_status_and_backoff_survive_pause_and_local_transfer(
    tmp_path, monkeypatch
):
    path = tmp_path / "broker.db"
    store = SQLiteStore(path)
    calls = []

    async def read(self, cursor):
        calls.append(cursor)
        if cursor is None:
            return Batch("first")
        httpx2.Response(
            429,
            request=httpx2.Request("GET", "https://example.com"),
            headers={"Retry-After": "7200"},
        ).raise_for_status()

    monkeypatch.setattr(Monitor, "read", read)
    server = build_server(path, scheduler="dagster")
    async with Client(server):
        await server.get_plugin(CodeMonitors).create_monitor(
            "saved", type="pypi", config={"package": "demo"}
        )
        await wait_due(store, "saved")
        assert await run_due(store) == (1, 1)
        success = (await server.get_plugin(CodeMonitors).get_monitor("saved")).check
        assert success and success.last_success_at
        with store._transaction(write=True) as db:
            db.execute("UPDATE feed_polls SET checked=checked-601")
        assert await run_due(store) == (1, 0)
        await server.get_plugin(CodeMonitors).update_monitor("saved", paused=True)
        check = (await server.get_plugin(CodeMonitors).get_monitor("saved")).check
        assert check and check.status == "retrying"
        assert check.last_success_at == success.last_success_at
        await server.get_plugin(CodeMonitors).update_monitor("saved", paused=False)
        assert await wait_due(store, "saved", time.time() + 7201) == "first"
    local = build_server(path, scheduler="local")
    async with Client(local), asyncio.timeout(3):
        while True:
            check = (await local.get_plugin(CodeMonitors).get_monitor("saved")).check
            if check and check.status == "retrying":
                break
            await asyncio.sleep(0.01)
        assert calls == [None, "first"]
        assert not due_polls(store, time.time() + 7201)


class Stuck(Monitor):
    event_models = MappingProxyType({"found": Message})

    async def poll(self, cursor):
        await asyncio.sleep(30)


async def test_feed_sets_its_own_check_timeout(tmp_path):
    store = SQLiteStore(tmp_path / "timeout.db")
    source = Stuck("stuck", timeout=0.05)
    [feed] = store.install([Definition(name="stuck", type="installed", config={})])
    store.schedule_polls([(feed, source.every)])
    async with asyncio.timeout(5):
        assert not await check(store, feed, None, lambda _: source)
    status = store.poll_status(feed)
    assert status and (status.status, status.error) == ("retrying", "TimeoutError")
    with pytest.raises(ValueError, match="timeout"):
        Stuck("stuck", timeout=0)


class Last(Monitor):
    event_models = MappingProxyType({"found": Message})

    async def poll(self, cursor):
        return Batch("end", {"1": Message(topic="last", message="done")}, done=True)


async def test_installed_feed_stays_finished_after_a_restart(tmp_path):
    path = tmp_path / "finished.db"
    server = build_server(path, items=[Last("last")], scheduler="local")
    async with asyncio.timeout(5), Client(server):
        while (
            await server.get_plugin(CodeMonitors).get_monitor("last")
        ).status != "completed":
            await asyncio.sleep(0.01)
    store = SQLiteStore(path)
    store.tick(datetime.now(UTC) + timedelta(days=2))
    server = build_server(path, items=[Last("last")], scheduler="local")
    async with Client(server):
        assert (
            await server.get_plugin(CodeMonitors).get_monitor("last")
        ).status == "completed"
