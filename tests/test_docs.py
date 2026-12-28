"""Run the standalone listener and examples from the Mintlify guides."""

import asyncio
import json
import re
import runpy
import shlex
import subprocess
import sys
from collections import Counter
from contextlib import AsyncExitStack, aclosing, suppress
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from textwrap import dedent
from zoneinfo import ZoneInfo

import httpx2
import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import (
    EventOccurrence,
    EventsClientExtension,
    new_webhook_secret,
    poll_events_mcp,
    subscribe_events,
)
from support import build_server, next_push, sent, serve, skip_ahead

from croncierge import (
    AllowedWebhooks,
    Croncierge,
    Monitor,
    catalog,
    npm,
    public_monitor,
    public_sources,
    weather,
)
from croncierge._ai import installed
from croncierge._http import PublicMonitor
from croncierge.broker import Broker
from croncierge.definitions import Definition
from croncierge.events import producer_event
from croncierge.sqlite import SQLiteStore

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
CATALOG_FAMILIES = ("pypi", "npm", "github", "statuspage", "earthquake")


def blocks(path, language):
    pattern = rf"^ *```{language} *([^\n]*)\n(.*?)^ *``` *$"
    return [
        (name, dedent(source))
        for name, source in re.findall(
            pattern, path.read_text(), re.MULTILINE | re.DOTALL
        )
    ]


def arguments(page):
    return [(name, json.loads(body)) for name, body in blocks(DOCS / page, "json")]


def example(tmp_path, page, filename, **replacements):
    source = dict(blocks(DOCS / page, "python"))[filename]
    for original, local in replacements.items():
        assert original in source
        source = source.replace(original, local)
    script = tmp_path / filename
    script.write_text(source, encoding="utf-8")
    return runpy.run_path(str(script))


async def test_tool_reference_examples_work_through_mcp(tmp_path, monkeypatch):
    for provider in ("ANTHROPIC", "OPENAI", "TYPESAFE"):
        monkeypatch.setenv(f"{provider}_API_KEY", "unused")
    tools = dict(arguments("reference/tools.mdx"))
    # The page says that the other plugins for monitors have these too.
    shared = [name for name in tools if "code_monitor" in name]
    for kind in ("agent", "decision"):
        tools |= {name.replace("code", kind): tools[name] for name in shared}
    if not installed():
        # Dagster AI needs Python below 3.14.
        gone = re.compile("_(agent|decision)_monitor")
        tools = {name: args for name, args in tools.items() if not gone.search(name)}
    async with Client(build_server(tmp_path / "demo.db")) as client:
        assert set(tools) == {tool.name for tool in await client.list_tools()}
        for name, args in tools.items():
            if name.startswith("create_") and name.endswith("_monitor"):
                assert args["preview"] is True
                preview = await client.call_tool(name, args)
                assert preview.structured_content["preview"]
        assert not (await client.call_tool("list_code_monitors", {})).data
        created = await client.call_tool("create_clock", tools["create_clock"])
        assert created.structured_content["name"] == "review"
        assert len(created.structured_content["upcoming"]) == 1
        listing = await client.call_tool("list_clocks", tools["list_clocks"])
        assert "review" in {
            item["name"] for item in listing.structured_content["result"]
        }
        details = await client.call_tool("get_clock", tools["get_clock"])
        assert "clock.fired" in details.structured_content["events"]
        changed = await client.call_tool("update_clock", tools["update_clock"])
        assert changed.structured_content["status"] == "paused"
        await client.call_tool("create_channel", tools["create_channel"])
        kept = await client.call_tool("update_channel", tools["update_channel"])
        assert kept.structured_content["retention"] == "30d"
        watch = tools["create_pypi_monitor"] | {"preview": False}
        await client.call_tool("create_pypi_monitor", watch)
        found = await client.call_tool("get_code_monitor", tools["get_code_monitor"])
        assert "pypi.release" in found.structured_content["events"]
        paused = await client.call_tool(
            "update_code_monitor", tools["update_code_monitor"]
        )
        assert paused.structured_content["status"] == "paused"
        await client.call_tool("create_task", tools["create_task"])
        for tool in (
            "delete_clock",
            "delete_channel",
            "delete_code_monitor",
            "delete_board",
        ):
            removed = await client.call_tool(tool, tools[tool])
            assert removed.structured_content["result"] is True, tool


async def test_message_reference_examples_work_through_mcp(tmp_path):
    name = "message.published"
    tools = dict(arguments("reference/tools.mdx"))
    request = tools["post"]
    documented = EventOccurrence.model_validate(
        dict(arguments("reference/event.mdx"))[name]
    )
    assert documented.name == "messages"
    async with Client(
        build_server(tmp_path / "agenda.db"), extensions=[EventsClientExtension()]
    ) as client:
        await client.call_tool("create_channel", {"name": request["channel"]})
        filters = {"agent": "me", "channels": [request["channel"]]}
        cursor = (await poll_events_mcp(client, "messages", filters)).cursor
        result = await client.call_tool("post", request)
        [event] = (
            await poll_events_mcp(client, "messages", filters, cursor=cursor)
        ).events
        history = await client.call_tool("list_events", tools["list_events"])
        [item] = history.structured_content["events"]
        assert item["event_id"] == event.event_id
        removed = await client.call_tool(
            "delete_message", {"message_id": event.event_id, "from": request["from"]}
        )
        assert removed.structured_content["result"] is True
        empty = await client.call_tool("list_events", tools["list_events"])
        assert not empty.structured_content["events"]
    receipt = result.structured_content
    assert receipt["event_id"] == event.event_id
    assert datetime.fromisoformat(receipt["timestamp"]) == datetime.fromisoformat(
        event.timestamp
    )
    assert event.name == "messages"
    expected = documented.data["payload"] | {"thread": event.event_id}
    assert event.data == documented.data | {"payload": expected}


def test_calendar_examples_use_the_dates_and_cadence_in_the_guide():
    now = datetime(2028, 6, 12, 12, tzinfo=UTC)
    schedules = []
    for index, (tool, args) in enumerate(arguments("clocks.mdx")):
        assert tool == "create_clock"
        assert args.pop("preview", False) == (index >= 2)
        schedule = Definition.create(
            args.pop("name"), now=now, type="clock", config=args
        ).clock
        assert schedule is not None
        schedules.append(schedule)
    assert [s.next_at.hour for s in schedules] == [12, 13, 13, 13]
    assert [s.next_at.minute for s in schedules] == [1, 0, 0, 0]
    assert [t.strftime("%H:%M") for t in schedules[2].preview()] == [
        "09:00",
        "09:10",
        "09:20",
    ]
    assert [t.weekday() for t in schedules[3].preview()] == [0, 1, 2]


def test_documented_event_matches_the_documented_request(tmp_path):
    raw = dict(arguments("reference/event.mdx"))["clock.fired"]
    event = EventOccurrence.model_validate(raw)
    assert event.name == "clocks"
    request = dict(arguments("reference/tools.mdx"))["create_clock"]
    now = datetime(2028, 6, 12, 13, tzinfo=UTC)
    definition = Definition.create(
        request.pop("name"), now=now, type="clock", config=request
    )
    assert definition.clock is not None
    store = SQLiteStore(tmp_path / "clock.db")
    store.create(definition)
    store.tick(definition.clock.next_at)
    [actual] = sent(store)
    assert datetime.fromisoformat(event.timestamp) == actual.timestamp
    assert event.data == actual.data.model_dump(mode="json")


def test_copyable_prompts_name_croncierge_in_their_body():
    missing = []
    for page in sorted(DOCS.rglob("*")):
        if page.suffix not in {".md", ".mdx"}:
            continue
        text = page.read_text()
        for prompt in re.finditer(r"<Prompt\b[^>]*>(.*?)</Prompt>", text, re.DOTALL):
            if not re.search(r"\bCroncierge\b", prompt[1]):
                line = text.count("\n", 0, prompt.start()) + 1
                missing.append(f"{page.relative_to(DOCS)}:{line}")
    assert not missing, "Prompt body must name Croncierge: " + ", ".join(missing)


def test_docs_list_the_fixed_incident_services():
    snippet = "snippets/catalog/incidents.mdx"
    documented = re.findall(r"`([^`\n]+)`", (DOCS / snippet).read_text())
    readme = (ROOT / "monitors" / "README.md").read_text()
    [status_line] = [
        line for line in readme.splitlines() if line.startswith("**Service incidents**")
    ]
    github_inventory = [
        f"statuspage/{name}" for name in re.findall(r"`([^`]+)`", status_line)
    ]
    expected = {
        info.id for info in public_sources() if info.id.startswith("statuspage/")
    }
    assert Counter(documented) == Counter(expected)
    assert Counter(github_inventory) == Counter(expected)
    assert snippet in (DOCS / "monitors/code.mdx").read_text()
    assert snippet in (DOCS / "monitors/statuspage.mdx").read_text()


async def test_earthquake_example_matches_the_public_threshold_schema(tmp_path):
    examples = dict(arguments("monitors/earthquake.mdx"))
    request = examples["create_earthquake_monitor"]
    minimum = request["min_magnitude"]
    assert minimum <= examples["data"]["payload"]["details"]["magnitude"]
    async with Client(build_server(tmp_path / "earthquake-schema.db")) as client:
        tools = {tool.name: tool for tool in await client.list_tools()}
    schema = tools["create_earthquake_monitor"].input_schema
    threshold = schema["properties"]["min_magnitude"]
    assert threshold["type"] == "number"
    assert threshold["minimum"] == 0
    assert threshold["maximum"] == 10
    assert threshold["multipleOf"] == 0.1
    assert threshold["default"] == 4.5


@pytest.fixture(scope="module")
def catalog_snapshots():
    # Compact projections of public API responses, with an earlier baseline.
    return json.loads((ROOT / "tests/fixtures/catalog-examples.json").read_text())


@pytest.mark.parametrize("page", CATALOG_FAMILIES)
async def test_docs_catalog_family_examples_work_through_mcp(
    tmp_path, monkeypatch, catalog_snapshots, page
):
    examples = dict(arguments(f"monitors/{page}.mdx"))
    [tool] = [name for name in examples if name.startswith("create_")]
    request = examples[tool]
    filters = examples["code-monitors"]
    sample = catalog_snapshots[page]
    if page == "statuspage":
        assert request["service"] == "github"

    def snapshot(http_request):
        assert http_request.method == "GET"
        assert str(http_request.url) == sample["url"]
        last = http_request.headers.get("If-None-Match")
        if last == '"updated"':
            return httpx2.Response(304)
        stage = "baseline" if last is None else "updated"
        return httpx2.Response(200, headers={"ETag": f'"{stage}"'}, json=sample[stage])

    def stub_client():
        return httpx2.AsyncClient(transport=httpx2.MockTransport(snapshot))

    producer = Broker.producer

    def fast_producer(self, definition):
        source = producer(self, definition)
        return (
            replace(source, every=0.05) if isinstance(source, PublicMonitor) else source
        )

    monkeypatch.setattr(catalog, "_client", stub_client)
    monkeypatch.setattr(npm, "_client", stub_client)
    monkeypatch.setattr(Broker, "producer", fast_producer)
    async with (
        Client(
            build_server(tmp_path / "catalog.db", scheduler="local"),
            extensions=[EventsClientExtension()],
        ) as client,
        asyncio.timeout(10),
        AsyncExitStack() as stack,
        asyncio.TaskGroup() as tasks,
    ):
        incoming, cursor = await next_push(
            client, "code-monitors", filters, stack, tasks
        )
        receipt = (await client.call_tool(tool, request)).structured_content
        assert {"name": receipt["name"], **receipt["config"]} == request
        assert examples["data"]["type"] in receipt["events"]
        event = await incoming
        assert event.data == examples["data"]
        replay = await poll_events_mcp(client, "code-monitors", filters, cursor=cursor)
        assert replay.events == [event]


async def test_rain_guide_alerts_when_tomorrows_forecast_crosses_threshold(
    tmp_path, monkeypatch
):
    examples = dict(arguments("monitors/weather.mdx"))
    request = examples["create_weather_monitor"]
    filters = examples["code-monitors"]
    zone = ZoneInfo("America/Los_Angeles")
    observed_at = datetime(2026, 12, 25, 22, tzinfo=UTC)

    class ForecastClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return observed_at.astimezone(tz)

    monkeypatch.setattr(weather, "datetime", ForecastClock)
    tomorrow = observed_at.astimezone(zone).date() + timedelta(days=1)
    midnight = datetime.combine(tomorrow, datetime.min.time(), zone)
    peak = midnight.replace(hour=12)
    first = midnight.astimezone(UTC)
    last = (midnight + timedelta(days=1)).astimezone(UTC)
    reads = 0

    def respond(upstream):
        nonlocal reads
        assert upstream.method == "GET"
        if upstream.url.path == "/points/47.6100,-122.3300":
            return httpx2.Response(
                200,
                json={
                    "properties": {
                        "gridId": "SEW",
                        "gridX": 124,
                        "gridY": 67,
                        "timeZone": zone.key,
                    }
                },
            )
        assert str(upstream.url) == (
            "https://api.weather.gov/gridpoints/SEW/124,67/forecast/hourly"
        )
        reads += 1
        periods = []
        for n in range(int((last - first).total_seconds() / 3600)):
            hour = first + timedelta(hours=n)
            periods.append(
                {
                    "startTime": hour.isoformat(),
                    "endTime": (hour + timedelta(hours=1)).isoformat(),
                    "shortForecast": "Rain Likely",
                    "probabilityOfPrecipitation": {
                        "unitCode": "wmoUnit:percent",
                        "value": 60 if reads > 1 and hour == peak else 40,
                    },
                }
            )
        return httpx2.Response(200, json={"properties": {"periods": periods}})

    monkeypatch.setattr(
        weather,
        "client",
        lambda: httpx2.AsyncClient(transport=httpx2.MockTransport(respond)),
    )
    producer = Broker.producer

    def fast_producer(self, definition):
        source = producer(self, definition)
        assert isinstance(source, Monitor)
        return replace(source, every=0.05)

    monkeypatch.setattr(Broker, "producer", fast_producer)
    async with (
        Client(
            build_server(tmp_path / "rain.db", scheduler="local"),
            extensions=[EventsClientExtension()],
        ) as client,
        asyncio.timeout(10),
        AsyncExitStack() as stack,
        asyncio.TaskGroup() as tasks,
    ):
        incoming, cursor = await next_push(
            client, "code-monitors", filters, stack, tasks
        )
        receipt = (
            await client.call_tool("create_weather_monitor", request)
        ).structured_content
        assert receipt["name"] == "seattle-rain"
        assert {"name": receipt["name"], **receipt["config"]} == request
        assert set(receipt["events"]) == {"rain.forecast"}
        event = await incoming
        assert reads >= 2
        assert event.data == {
            "name": "seattle-rain",
            "type": "rain.forecast",
            "payload": {
                "date": tomorrow.isoformat(),
                "timezone": zone.key,
                "hour": peak.isoformat(),
                "probability": 60,
                "summary": "Rain Likely",
            },
        }
        replay = await poll_events_mcp(client, "code-monitors", filters, cursor=cursor)
        assert replay.events == [event]


async def test_documented_catalog_event_matches_a_parsed_github_release(
    monkeypatch, catalog_snapshots
):
    documented = EventOccurrence.model_validate(
        dict(arguments("reference/event.mdx"))["github.release"]
    )
    source = public_monitor("github/astral-sh/uv")
    sample = catalog_snapshots["github_uv_reference"]
    responses = iter((sample["baseline"], sample["updated"]))

    def snapshot(request):
        assert request.method == "GET"
        assert str(request.url) == sample["url"]
        return httpx2.Response(200, json=next(responses))

    monkeypatch.setattr(
        catalog,
        "_client",
        lambda: httpx2.AsyncClient(transport=httpx2.MockTransport(snapshot)),
    )
    baseline = await source.read(None)
    assert baseline is not None and not baseline.events
    changes = await source.read(baseline.cursor)
    assert changes is not None
    [update] = changes.events.values()
    definition = Definition.create(
        source.name,
        type="catalog",
        config={"source": source.name},
        now=datetime.now(UTC),
    )
    assert documented.name == "code-monitors"
    assert documented.data == producer_event(definition, source, update).model_dump(
        mode="json"
    )


@pytest.fixture
async def private_endpoint(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CRONCIERGE_TOKEN", "docs-token")
    server = example(tmp_path, "hosting.mdx", "private_server.py")["server"]
    async with serve(server.http_app()) as (url, _):
        yield url + "/mcp"


async def test_messages_guide_request_and_reply(private_endpoint):
    request, reply = arguments("messages.mdx")

    def client():
        return Client(
            private_endpoint, auth="docs-token", extensions=[EventsClientExtension()]
        )

    async with (
        asyncio.timeout(10),
        client() as caller,
        client() as worker,
        AsyncExitStack() as stack,
        asyncio.TaskGroup() as tasks,
    ):
        results, _ = await next_push(
            caller,
            "messages",
            {"agent": "author"},
            stack,
            tasks,
        )
        requests, _ = await next_push(
            worker,
            "messages",
            {"agent": "reviewer"},
            stack,
            tasks,
        )
        sent = await caller.call_tool(*request)
        job = await requests
        assert job.event_id == sent.structured_content["event_id"]
        assert not results.done()

        tool, answer = reply
        response = await worker.call_tool(tool, {**answer, "message_id": job.event_id})
        report = await results
        assert report.event_id == response.structured_content["event_id"]
        assert report.event_id != job.event_id
        assert [report.data["payload"]["from"]] == request[1]["to"]
        assert report.data["payload"]["to"] == [job.data["payload"]["from"]]
        assert report.data["payload"]["in_reply_to"] == job.event_id
        assert report.data["payload"]["thread"] == job.event_id

    async with client() as returning:
        history = await returning.call_tool(
            "list_events", {"plugin": "messages", "name": "reviews"}
        )
        assert history.structured_content["events"] == [
            {
                k: v
                for k, v in sent.structured_content.items()
                if k != "channel_created"
            },
            response.structured_content,
        ]


async def test_subscriptions_guide_push_worker(tmp_path, private_endpoint, capsys):
    async with asyncio.timeout(15):
        worker = example(
            tmp_path,
            "subscriptions.mdx",
            "worker.py",
            **{"http://127.0.0.1:8765/mcp": private_endpoint},
        )
        task = asyncio.create_task(worker["listen"]())
        try:
            request = dict(arguments("reference/tools.mdx"))["create_clock"]
            async with Client(private_endpoint, auth="docs-token") as caller:
                await caller.call_tool("create_clock", short_alarm(request))
                record = await first_retained_event(caller, request["name"])
            output = ""
            while not task.done():
                output += capsys.readouterr().out
                if record["event_id"] in output:
                    assert request["note"] in output
                    assert request["name"] in output
                    assert request["context"]["package"] in output
                    break
                await asyncio.sleep(0.05)
            else:
                await task
                raise AssertionError("Listener stopped before receiving the callback")
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task


async def first_retained_event(client, feed):
    while True:
        result = await client.call_tool(
            "list_events", {"plugin": "clocks", "name": feed}
        )
        if result.structured_content["events"]:
            [record] = result.structured_content["events"]
            return record
        await asyncio.sleep(0.05)


def short_alarm(request):
    return {**request, "when": "in 2s"}


async def test_standalone_listener_receives_documented_schedule(private_endpoint):
    request = dict(arguments("reference/tools.mdx"))["create_clock"]
    listener = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "croncierge.cli",
        "listen",
        "--type",
        "clock.fired",
        "--url",
        private_endpoint,
        "--once",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    assert listener.stderr is not None
    try:
        async with asyncio.timeout(15):
            while line := await listener.stderr.readline():
                if line.startswith(b"Listening"):
                    break
            else:
                pytest.fail("Listener exited before its push stream was ready")
            async with Client(private_endpoint, auth="docs-token") as caller:
                receipt = await caller.call_tool("create_clock", short_alarm(request))
            raw, errors = await listener.communicate()
            assert listener.returncode == 0, errors.decode()
            event = EventOccurrence.model_validate_json(raw)
            assert event.name == "clocks"
            assert event.data["name"] == request["name"]
            assert event.data["type"] == "clock.fired"
            payload = event.data["payload"]
            [due] = receipt.structured_content["upcoming"]
            assert datetime.fromisoformat(
                payload["scheduled_for"]
            ) == datetime.fromisoformat(due)
            assert payload["note"] == request["note"]
            assert payload["context"] == request["context"]
    finally:
        if listener.returncode is None:
            listener.terminate()
            await listener.wait()


async def test_webhook_receiver_and_subscription_examples(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CRONCIERGE_TOKEN", "docs-token")
    monkeypatch.setenv("RECEIVER_SECRET", new_webhook_secret())
    monkeypatch.delenv("RECEIVER_CURSOR", raising=False)
    receiver = example(tmp_path, "subscriptions.mdx", "receiver.py")["app"]
    auth = example(tmp_path, "hosting.mdx", "private_server.py")["auth"]
    async with serve(receiver, tmp_path) as (origin, tls), asyncio.timeout(15):
        hooks = AllowedWebhooks(
            [origin], allow_private_addresses=True, ssl_context=tls, interval=0.1
        )
        scheduler = build_server(tmp_path / "webhooks.db", auth=auth, webhooks=hooks)
        async with serve(scheduler.http_app()) as (url, _):
            endpoint = url + "/mcp"
            subscriber = example(
                tmp_path,
                "subscriptions.mdx",
                "subscribe.py",
                **{
                    "http://127.0.0.1:8765/mcp": endpoint,
                    "https://hooks.example.org": origin,
                },
            )
            await subscriber["subscribe"]()
            async with Client(endpoint, auth="docs-token") as caller:
                request = dict(arguments("reference/tools.mdx"))["create_clock"]
                await caller.call_tool("create_clock", short_alarm(request))
                record = await first_retained_event(caller, request["name"])
            while record["event_id"] not in capsys.readouterr().out:
                await asyncio.sleep(0.05)


async def test_wheels_guide_emits_a_new_build_after_its_baseline(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    dist = tmp_path / "dist"
    dist.mkdir()
    (dist / "existing-1.0-py3-none-any.whl").write_bytes(b"existing")
    [feed] = example(tmp_path, "monitors/code.mdx", "wheels.py")["monitors"]
    server = build_server(
        tmp_path / "wheels.db", items=[replace(feed, every=0.05)], scheduler="local"
    )
    book = SQLiteStore(tmp_path / "wheels.db")

    async with (
        Client(server, extensions=[EventsClientExtension()]) as client,
        asyncio.timeout(10),
    ):
        subscription = subscribe_events(
            client, "code-monitors", {"monitors": ["local-wheels"]}, delivery="push"
        )
        async with (
            aclosing(aiter(subscription)) as stream,
            asyncio.TaskGroup() as tasks,
        ):
            incoming = tasks.create_task(anext(stream))
            while (
                subscription.cursor is None
                or book.position(book.get("local-wheels")) is None
            ):
                assert not incoming.done()
                await asyncio.sleep(0.01)

            wheel = dist / "example-1.0-py3-none-any.whl"
            wheel.write_bytes(b"new build")
            event = await incoming
            assert event.data == {
                "name": "local-wheels",
                "type": "wheel.built",
                "payload": {"file": wheel.name},
            }


async def test_reviews_guide_forwards_only_the_branch_of_passing_builds(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    command = next(
        body
        for _, body in blocks(DOCS / "monitors/code.mdx", "bash")
        if "--input-json" in body
    )
    args = shlex.split(command)
    report = json.loads(args[args.index("--input-json") + 1])
    upstream = build_server(tmp_path / "upstream.db")
    book = SQLiteStore(tmp_path / "reviews.db")
    async with serve(upstream.http_app()) as (base, _), asyncio.timeout(10):
        url = f"{base}/mcp"
        relay = example(
            tmp_path,
            "monitors/code.mdx",
            "reviews.py",
            **{"http://127.0.0.1:8765/mcp": url},
        )["server"]
        async with (
            Client(url) as publisher,
            Client(relay, extensions=[EventsClientExtension()]) as reviewer,
        ):
            await publisher.call_tool("create_channel", {"name": report["channel"]})
            subscription = subscribe_events(
                reviewer,
                "code-monitors",
                {"monitors": ["passed-builds"]},
                delivery="push",
            )
            async with (
                aclosing(aiter(subscription)) as stream,
                asyncio.TaskGroup() as tasks,
            ):
                incoming = tasks.create_task(anext(stream))
                while subscription.cursor is None:
                    assert not incoming.done()
                    await asyncio.sleep(0.01)
                failed = {
                    **report,
                    "context": {**report["context"], "status": "failed"},
                }
                # A skipped event still checkpoints the relay, proving its upstream
                # stream is active before the documented successful build is sent.
                while book.position(book.get("passed-builds")) is None:
                    await publisher.call_tool("post", failed)
                    await asyncio.sleep(0.05)
                assert not incoming.done()

                await publisher.call_tool("post", report)
                assert (await incoming).data == {
                    "name": "passed-builds",
                    "type": "review.ready",
                    "payload": {"branch": report["context"]["branch"]},
                }


async def test_configurable_wheels_type_from_guide(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    scope = example(tmp_path, "monitors/code.mdx", "wheels.py")
    [source] = [
        body
        for _, body in blocks(DOCS / "monitors/code.mdx", "python")
        if 'MonitorType("wheels"' in body
    ]
    script = tmp_path / "configurable_wheels.py"
    script.write_text(source, encoding="utf-8")
    monitor_types = runpy.run_path(str(script), init_globals=scope)["monitor_types"]
    server = build_server(
        tmp_path / "checks.db", types=monitor_types, scheduler="local"
    )
    async with Client(server) as client:
        tools = {t.name: t for t in await client.list_tools()}
        schema = tools["create_wheels_monitor"].input_schema
        assert "seconds" in schema["properties"]
        request = dict(arguments("monitors/code.mdx"))["create_wheels_monitor"]
        result = await client.call_tool("create_wheels_monitor", request)
        details = result.structured_content
        assert details["config"] == {"seconds": 30}
        assert (
            details["events"]["wheel.built"]["properties"]["file"]["type"] == "string"
        )


async def test_plugins_guide_announces_a_free_place(tmp_path, monkeypatch):
    namespace = example(tmp_path, "plugins.mdx", "reservations.py")
    server = Croncierge(tmp_path / "broker.db")
    server.add_plugin(namespace["reservations"])
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        filters = {"places": ["staging"]}
        cursor = (await poll_events_mcp(client, "reservations", filters)).cursor
        staging = {"place": "staging", "minutes": 30}
        await client.call_tool("reserve", {**staging, "from": "ann"})
        with pytest.raises(ToolError, match="ann has staging until"):
            await client.call_tool("reserve", {**staging, "from": "bob"})
        skip_ahead(monkeypatch, timedelta(hours=1))
        other = {"place": "production", "minutes": 30, "from": "ann"}
        await client.call_tool("reserve", other)
        async with asyncio.timeout(5):
            while not (
                batch := await poll_events_mcp(
                    client, "reservations", filters, cursor=cursor
                )
            ).events:
                await asyncio.sleep(0.02)
        [event] = batch.events
        assert event.data == {
            "name": "staging",
            "type": "place.free",
            "payload": {"place": "staging"},
        }
        await client.call_tool("reserve", {**staging, "from": "bob"})


async def test_welcome_plugin_wakes_agents_when_a_passing_branch_breaks(tmp_path):
    server = build_server(tmp_path / "builds.db")
    server.add_plugin(example(tmp_path, "welcome.mdx", "builds.py")["builds"])
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        filters = {"branches": ["main"]}
        cursor = (await poll_events_mcp(client, "builds", filters)).cursor
        for passed in (False, True, False, False):
            build = {"branch": "main", "passed": passed}
            await client.call_tool("report_build", build)
        batch = await poll_events_mcp(client, "builds", filters, cursor=cursor)
        assert [event.data for event in batch.events] == [
            {"name": "main", "type": "build.broke", "payload": {"branch": "main"}}
        ]


async def test_task_reference_examples_work_through_mcp(tmp_path):
    tools = dict(arguments("reference/tools.mdx"))
    async with Client(build_server(tmp_path / "agenda.db")) as client:
        created = await client.call_tool("create_task", tools["create_task"])
        task = {"task_id": created.structured_content["task_id"]}
        for name in ("claim_task", "update_task", "finish_task"):
            listing = await client.call_tool("list_tasks", tools["list_tasks"])
            assert len(listing.structured_content["result"]) == 1
            result = await client.call_tool(name, tools[name] | task)
            assert result.structured_content["holder"] == "fixer-1"
        assert result.structured_content["status"] == "done"
        listing = await client.call_tool("list_tasks", tools["list_tasks"])
        assert listing.structured_content["result"] == []


@pytest.mark.parametrize(
    ("page", "source", "test"),
    [
        ("welcome.mdx", "builds.py", "test_builds.py"),
        ("monitors/code.mdx", "wheels.py", "test_wheels.py"),
    ],
)
def test_testing_guide_examples_pass(tmp_path, page, source, test):
    for guide, name in ((page, source), ("testing.mdx", test)):
        code = dict(blocks(DOCS / guide, "python"))[name]
        (tmp_path / name).write_text(code, encoding="utf-8")
    command = [sys.executable, "-m", "pytest", "-q", "-o", "asyncio_mode=auto", test]
    result = subprocess.run(
        command, cwd=tmp_path, capture_output=True, text=True, check=False
    )
    assert result.returncode == 0, result.stdout
