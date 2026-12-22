"""Run the examples users copy from the README and Mintlify guides."""

import asyncio
import json
import re
import runpy
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from textwrap import dedent

import pytest
from fastmcp import Client
from fastmcp_events import EventOccurrence, new_webhook_secret
from support import serve

from croncierge import EVENT, AllowedWebhooks, Fired, Schedule, create_server

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"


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
    script = tmp_path / (filename or "readme.py")
    script.write_text(source, encoding="utf-8")
    return runpy.run_path(str(script))


async def test_readme_and_reference_work_through_mcp(tmp_path):
    [(_, request)] = blocks(ROOT / "README.md", "json")
    tools = dict(arguments("reference/tools.mdx"))
    async with Client(create_server(tmp_path / "demo.db")) as client:
        assert set(tools) == {tool.name for tool in await client.list_tools()}

        first = await client.call_tool("create_schedule", json.loads(request))
        assert first.structured_content["schedule"]["topic"] == "releases"
        created = await client.call_tool("create_schedule", tools["create_schedule"])
        schedule = created.structured_content["schedule"]
        preview = await client.call_tool("preview_schedule", tools["preview_schedule"])
        assert len(preview.structured_content["result"]) == 3
        listing = await client.call_tool("list_schedules", tools["list_schedules"])
        assert schedule in listing.structured_content["result"]

        for tool in ("update_schedule", "cancel_schedule"):
            tools[tool]["schedule_id"] = schedule["id"]
        changed = await client.call_tool("update_schedule", tools["update_schedule"])
        assert changed.structured_content["schedule"]["paused"]
        removed = await client.call_tool("cancel_schedule", tools["cancel_schedule"])
        assert removed.structured_content["result"] is True


def test_calendar_examples_use_the_dates_and_cadence_in_the_guide():
    now = datetime(2028, 6, 12, 12, tzinfo=UTC)
    schedules = []
    for name, args in arguments("schedules.mdx"):
        if name == "preview_schedule":
            args["name"] = "Preview"
        schedules.append(Schedule.create(now=now, **args))
    assert [s.next_at.hour for s in schedules] == [12, 13, 13, 13]
    assert [s.next_at.minute for s in schedules] == [15, 0, 0, 0]
    assert [t.strftime("%H:%M") for t in schedules[2].preview()] == [
        "09:00",
        "09:10",
        "09:20",
    ]
    assert [t.weekday() for t in schedules[3].preview()] == [0, 1, 2]


def test_documented_event_matches_the_documented_request():
    [(name, raw)] = arguments("reference/event.mdx")
    event = EventOccurrence.model_validate(raw)
    assert name == event.name == EVENT
    request = dict(arguments("reference/tools.mdx"))["create_schedule"]
    schedule = Schedule.create(
        **request, now=datetime(2028, 6, 12, 13, tzinfo=UTC)
    ).model_copy(update={"id": raw["data"]["schedule_id"]})
    actual = Fired.from_schedule(schedule)
    assert event.event_id == actual.event_id
    assert datetime.fromisoformat(event.timestamp) == schedule.next_at
    assert event.data == actual.model_dump(mode="json")


@pytest.mark.parametrize(
    "page, caption",
    [("subscriptions.mdx", "worker.py"), (ROOT / "README.md", "")],
    ids=["guide", "readme"],
)
async def test_private_server_and_push_worker_examples(
    tmp_path, monkeypatch, capsys, page, caption
):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CRONCIERGE_TOKEN", "docs-token")
    server = example(tmp_path, "hosting.mdx", "private_server.py")["server"]
    async with serve(server.http_app()) as (url, _), asyncio.timeout(15):
        endpoint = url + "/mcp"
        worker = example(
            tmp_path,
            page,
            caption,
            **{"http://127.0.0.1:8765/mcp": endpoint},
        )
        task = asyncio.create_task(worker["listen"]())
        try:
            async with Client(endpoint, auth="docs-token") as caller:
                result = await caller.call_tool(
                    "create_schedule",
                    {
                        "name": "Review",
                        "topic": "releases",
                        "when": "in 2s",
                        "context": {"build": 284},
                    },
                )
            while not task.done():
                line = capsys.readouterr().out
                if result.structured_content["schedule"]["id"] in line:
                    assert "Review" in line and "284" in line
                    break
                await asyncio.sleep(0.05)
            else:
                await task
                raise AssertionError("Listener stopped before receiving the callback")
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task


async def test_webhook_receiver_and_subscription_examples(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CRONCIERGE_TOKEN", "docs-token")
    monkeypatch.setenv("RECEIVER_SECRET", new_webhook_secret())
    monkeypatch.delenv("RECEIVER_CURSOR", raising=False)
    receiver = example(tmp_path, "webhooks.mdx", "receiver.py")["app"]
    auth = example(tmp_path, "hosting.mdx", "private_server.py")["auth"]
    async with serve(receiver, tmp_path) as (origin, tls), asyncio.timeout(15):
        hooks = AllowedWebhooks(
            [origin], allow_private_addresses=True, ssl_context=tls, interval=0.1
        )
        scheduler = create_server(tmp_path / "webhooks.db", auth=auth, webhooks=hooks)
        async with serve(scheduler.http_app()) as (url, _):
            endpoint = url + "/mcp"
            subscriber = example(
                tmp_path,
                "webhooks.mdx",
                "subscribe.py",
                **{
                    "http://127.0.0.1:8765/mcp": endpoint,
                    "https://hooks.example.org": origin,
                },
            )
            await subscriber["subscribe"]()
            async with Client(endpoint, auth="docs-token") as caller:
                result = await caller.call_tool(
                    "create_schedule",
                    {"name": "Review", "topic": "releases", "when": "in 1s"},
                )
            schedule = Schedule.model_validate(result.structured_content["schedule"])
            while Fired.from_schedule(schedule).event_id not in capsys.readouterr().out:
                await asyncio.sleep(0.05)
