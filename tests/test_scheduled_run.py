"""Opt in with CRONCIERGE_TEST_DAGSTER=1 to start a real local Dagster daemon."""

import asyncio
import os
from collections.abc import AsyncGenerator, Awaitable
from contextlib import aclosing, asynccontextmanager, suppress
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Literal

import httpx
import pytest
from dagster import (
    DagsterInstance,
    DagsterRun,
    DagsterRunStatus,
    RunsFilter,
)
from fastmcp import Client
from fastmcp_events import EventOccurrence, EventsClientExtension, subscribe_events
from pydantic import BaseModel
from support import build_server

from croncierge import Batch, Croncierge, Monitor, MonitorType, SQLiteStore
from croncierge._embedded import ui_port
from croncierge.storage import History

pytestmark = [
    pytest.mark.skipif(os.name != "posix", reason="requires private Unix sockets"),
    pytest.mark.skipif(
        os.getenv("CRONCIERGE_TEST_DAGSTER") != "1",
        reason="set CRONCIERGE_TEST_DAGSTER=1 to run the embedded daemon smoke test",
    ),
]


class Message(BaseModel):
    topic: str
    message: str
    context: dict


class ProbeSettings(BaseModel):
    """Read a test fixture on disk."""

    fixture: Literal["first", "second"]
    every: Literal[15, 60] = 15


class Probe(Monitor):
    """Defined in the test's own process, which Dagster can't import."""

    event_models = MappingProxyType({"probe": Message})

    def __init__(self, name: str, folder: Path, every: float) -> None:
        super().__init__(name, every=every)
        self.folder = folder

    async def poll(self, cursor):
        fixture = (self.folder / f"{self.name}.txt").read_text(encoding="utf-8")
        version, text = fixture.split("\n", 1)
        if cursor == version:
            return Batch(version)
        context = {"previous_cursor": cursor, "pid": os.getpid()}
        message = Message(topic=self.name, message=text, context=context)
        return Batch(version, {version: message})


@pytest.fixture
def broker(tmp_path: Path) -> Croncierge:
    def build(settings: ProbeSettings) -> Probe:
        return Probe(settings.fixture, tmp_path, settings.every)

    return build_server(
        tmp_path / "broker.db",
        scheduler="embedded",
        types=[MonitorType("probe", ProbeSettings, build)],
    )


def write_fixture(path: Path, name: str, version: str, message: str) -> None:
    pending = path / f"{name}.pending"
    pending.write_text(f"{version}\n{message}", encoding="utf-8")
    pending.replace(path / f"{name}.txt")


@asynccontextmanager
async def push_events(
    client: Client, feeds: list[str]
) -> AsyncGenerator[
    tuple[AsyncGenerator[EventOccurrence, None], asyncio.Task[EventOccurrence]], None
]:
    subscription = subscribe_events(
        client, "code-monitors", {"monitors": feeds}, delivery="push"
    )
    async with aclosing(aiter(subscription)) as stream, asyncio.TaskGroup() as tasks:
        pending = tasks.create_task(anext(stream))
        async with asyncio.timeout(10):
            while subscription.cursor is None:
                assert not pending.done(), "MCP push ended before it became active"
                await asyncio.sleep(0.01)
        yield stream, pending


async def receive(
    pending: Awaitable[EventOccurrence], phase: str, *, timeout: int = 110
) -> EventOccurrence:
    try:
        return await asyncio.wait_for(pending, timeout=timeout)
    except TimeoutError:
        pytest.fail(f"No MCP push event while {phase}. See embedded Dagster logs.")


async def find_run(instance: DagsterInstance, event: EventOccurrence) -> DagsterRun:
    """The successful run that was going when this event was recorded."""
    name = event.data["name"]
    at = datetime.fromisoformat(str(event.timestamp)).timestamp()
    records = []
    try:
        async with asyncio.timeout(20):
            while True:
                records = instance.get_run_records(
                    filters=RunsFilter(tags={"croncierge/monitor": name})
                )
                for record in records:
                    run = record.dagster_run
                    if (
                        run.status == DagsterRunStatus.SUCCESS
                        and record.start_time is not None
                        and record.end_time is not None
                        and record.start_time <= at <= record.end_time
                    ):
                        assert run.job_name.startswith(f"feed_{name}_")
                        return run
                await asyncio.sleep(0.25)
    except TimeoutError:
        seen = [(r.start_time, r.end_time, r.dagster_run.status) for r in records]
        pytest.fail(f"No successful Dagster job for {name} at {at}: {seen}")


async def wait_for_exit(group: int) -> None:
    try:
        async with asyncio.timeout(25):
            while True:
                try:
                    os.killpg(group, 0)
                except ProcessLookupError:
                    return
                await asyncio.sleep(0.25)
    except TimeoutError:
        pytest.fail(
            f"Embedded Dagster process group {group} survived last feed deletion."
        )


async def test_native_dagster_runs_new_feeds_and_pushes_durable_events(
    tmp_path: Path, broker: Croncierge
) -> None:
    path = tmp_path / "broker.db"
    dagster_home = tmp_path / "broker.db.dagster"

    async with Client(broker, extensions=[EventsClientExtension()]) as client:
        assert "create_probe_monitor" in {
            tool.name for tool in await client.list_tools()
        }
        async with push_events(client, ["first", "second"]) as (stream, pending):
            assert not dagster_home.exists(), "Dagster started with no polling feeds"

            write_fixture(tmp_path, "first", "1", "first sample")
            await client.call_tool(
                "create_probe_monitor",
                {"name": "first", "fixture": "first"},
            )
            first = await receive(pending, "starting the first native job")
            assert first.name == "code-monitors" and first.data["name"] == "first"
            assert first.data["payload"]["message"] == "first sample"
            context = first.data["payload"]["context"]
            assert context["previous_cursor"] is None
            assert context["pid"] == os.getpid()
            embedded = broker._broker.embedded
            assert embedded and embedded._proc
            group = embedded._proc.pid
            os.killpg(group, 0)

            with DagsterInstance.from_config(str(dagster_home)) as instance:
                first_run = await find_run(instance, first)
                assert {
                    "SENSOR",
                    "SCHEDULER",
                } <= instance.get_daemon_heartbeats().keys()

                write_fixture(tmp_path, "second", "1", "second sample")
                await client.call_tool(
                    "create_probe_monitor",
                    {"name": "second", "fixture": "second"},
                )
                write_fixture(tmp_path, "first", "2", "next first sample")
                observed = {}
                for _ in range(2):
                    event = await receive(anext(stream), "reloading native definitions")
                    observed[event.data["name"]] = event
                assert set(observed) == {"first", "second"}
                assert (
                    observed["first"].data["payload"]["message"] == "next first sample"
                )
                assert observed["second"].data["payload"]["message"] == "second sample"
                assert (
                    observed["first"].data["payload"]["context"]["previous_cursor"]
                    == "1"
                )
                next_first_run, second_run = await asyncio.gather(
                    find_run(instance, observed["first"]),
                    find_run(instance, observed["second"]),
                )
                runs = (first_run, next_first_run, second_run)
                assert len({run.run_id for run in runs}) == 3
                for run in runs:
                    assert (
                        run.tags.get("dagster/sensor_name") == f"{run.job_name}_sensor"
                    )

        store = SQLiteStore(path)
        for name, pushed, position in (
            ("first", [first, observed["first"]], "2"),
            ("second", [observed["second"]], "1"),
        ):
            result = await client.call_tool(
                "list_events", {"plugin": "code-monitors", "name": name}
            )
            history = History.model_validate(result.structured_content)
            assert [e.event_id for e in history.events] == [e.event_id for e in pushed]
            assert [e.data.model_dump(mode="json") for e in history.events] == [
                e.data for e in pushed
            ]
            assert store.position(store.get(name)) == position

        assert (
            await client.call_tool("delete_code_monitor", {"name": "first"})
        ).data is True
        os.killpg(group, 0)
        assert (
            await client.call_tool("delete_code_monitor", {"name": "second"})
        ).data is True
        await wait_for_exit(group)


async def test_native_minute_schedule_pushes_a_scheduled_event(
    tmp_path: Path, broker: Croncierge
) -> None:
    dagster_home = tmp_path / "broker.db.dagster"
    async with (
        Client(broker, extensions=[EventsClientExtension()]) as client,
        push_events(client, ["first"]) as (stream, pending),
    ):
        write_fixture(tmp_path, "first", "1", "initial sample")
        await client.call_tool(
            "create_probe_monitor",
            {"name": "first", "fixture": "first", "every": 60},
        )
        first = await receive(pending, "initializing the minute feed")
        assert first.data["payload"]["message"] == "initial sample"
        write_fixture(tmp_path, "first", "2", "scheduled sample")
        scheduled = await receive(
            anext(stream), "waiting for a UTC minute tick", timeout=145
        )
        assert scheduled.name == "code-monitors" and scheduled.data["name"] == "first"
        assert scheduled.data["payload"]["message"] == "scheduled sample"
        assert scheduled.data["payload"]["context"]["previous_cursor"] == "1"

        with DagsterInstance.from_config(str(dagster_home)) as instance:
            run = await find_run(instance, scheduled)
            assert run.tags.get("dagster/schedule_name") == f"{run.job_name}_schedule"
            scheduled_at = datetime.fromisoformat(
                run.tags[".dagster/scheduled_execution_time"]
            )
            assert scheduled_at.tzinfo == UTC
            assert scheduled_at.second == scheduled_at.microsecond == 0

        result = await client.call_tool(
            "list_events", {"plugin": "code-monitors", "name": "first"}
        )
        history = History.model_validate(result.structured_content)
        assert [item.event_id for item in history.events] == [
            first.event_id,
            scheduled.event_id,
        ]


async def test_dagster_ui_shows_runs_and_changes_nothing(
    tmp_path: Path, broker: Croncierge
) -> None:
    pytest.importorskip("dagster_webserver")
    embedded = broker._broker.embedded
    assert embedded
    embedded.ui = ui_port()
    async with (
        httpx.AsyncClient(base_url=f"http://127.0.0.1:{embedded.ui}") as ui,
        Client(broker, extensions=[EventsClientExtension()]) as client,
    ):

        async def ask(query: str) -> dict:
            response = await ui.post("/graphql", json={"query": query})
            return response.json()["data"]

        async def until_shown(query: str, text: str) -> None:
            async with asyncio.timeout(60):
                while True:
                    with suppress(httpx.TransportError):
                        if text in str(await ask(query)):
                            return
                    await asyncio.sleep(0.25)

        # Its address is on the splash screen, so it answers before any monitor exists.
        await until_shown("{ version }", "version")
        # The first check fails, because there is no file to read yet.
        await client.call_tool(
            "create_probe_monitor", {"name": "first", "fixture": "first"}
        )
        runs = "{ runsOrError { ... on Runs { results { jobName status } } } }"
        await until_shown(runs, "'FAILURE'")
        shown = await client.call_tool("get_code_monitor", {"name": "first"})
        assert shown.data["check"]["error"] == "FileNotFoundError"
        write_fixture(tmp_path, "first", "1", "first sample")
        await until_shown(runs, "'SUCCESS'")
        assert "feed_first_" in str(await ask(runs))
        refused = await ask('mutation { deleteRun(runId: "any") { __typename } }')
        assert refused["deleteRun"]["__typename"] == "UnauthorizedError"
