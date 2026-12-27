"""Run scheduled agents through the real Dagster AI loop with a local model."""

import asyncio
import json
import re
import sys
from collections import deque
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from fastmcp import Client

from croncierge import Feed, FeedError, SQLiteStore, cli, create_server
from croncierge._producers import check
from croncierge.agents import AgentConfig, agent_feed_type, web_agent_feed_type

TASK = "Tell me about storms near Seattle."


def test_agent_configuration():
    assert AgentConfig(task=TASK).every == "1h"
    for bad in ({"task": " "}, {"tools": []}, {"model": "other"}, {"every": "5s"}):
        with pytest.raises(ValueError):
            AgentConfig.model_validate({"task": TASK} | bad)


@pytest.fixture
def local(monkeypatch):
    sdk = pytest.importorskip("dagster_ai")
    models = pytest.importorskip("pydantic_ai.models")
    function = pytest.importorskip("pydantic_ai.models.function")
    messages = pytest.importorskip("pydantic_ai.messages")

    class Local(sdk.AI):
        def adapters(self):
            return {"local": sdk.StructuredGenerator("test")}

    turns, replies = [], deque()

    async def complete(history, info):
        [prompt] = [
            part.content
            for message in history
            for part in message.parts
            if part.part_kind == "user-prompt"
        ]
        turns.append((info.instructions, json.loads(json.loads(prompt)["text"])))
        reply = replies.popleft()
        if isinstance(reply, Exception):
            raise reply
        if isinstance(reply, float):
            await asyncio.sleep(reply)
            pytest.fail("The agent timeout was not enforced.")
        if isinstance(reply, str):
            part = messages.ToolCallPart(reply, {})
        else:
            part = messages.ToolCallPart(info.output_tools[0].name, reply)
        return messages.ModelResponse(parts=[part])

    infer = models.infer_model

    def fake(model, *args, **kwargs):
        if model == "test":
            return function.FunctionModel(complete)
        return infer(model, *args, **kwargs)

    monkeypatch.setattr(models, "infer_model", fake)

    def bind(*, tools=(), max_turns=8, min_every="15m", **settings):
        ai = Local(**{"generator": "local", "allow_external": True} | settings)
        return agent_feed_type(
            ai, tools=tools, max_turns=max_turns, min_every=min_every
        )

    return bind, turns, replies


def report(*titles, problem="", summary="Details.", **extra):
    return {
        "findings": [
            {"title": t, "summary": summary, "url": "https://example.com/storm"}
            for t in titles
        ],
        "problem": problem,
        **extra,
    }


async def test_agent_remembers_what_it_reported(local):
    bind, turns, replies = local
    feed = bind().build(AgentConfig(task=TASK))
    replies.extend([report("Storm watch"), report(), report("Storm watch", "Flood")])

    first = await feed.read(None)
    assert [e.payload.title for e in first.events.values()] == ["Storm watch"]
    instructions, context = turns[0]
    # The task steers the agent. Everything it gathered earlier is data.
    assert instructions.endswith(TASK) and TASK not in json.dumps(context)
    assert context["previous_check"] is None and context["reported"] == []

    quiet = await feed.read(first.cursor)
    assert not quiet.events
    _, context = turns[1]
    assert [item["title"] for item in context["reported"]] == ["Storm watch"]
    assert context["previous_check"] == context["reported"][0]["at"]

    # A model that repeats itself exactly cannot send the same news twice.
    later = await feed.read(quiet.cursor)
    assert {key: e.payload.title for key, e in later.events.items()} == {"2": "Flood"}


async def test_agent_memory_is_bounded(local):
    bind, turns, replies = local
    feed = bind().build(AgentConfig(task=TASK))
    cursor = None
    for batch in range(4):
        titles = [f"{batch}-{i}" for i in range(10)]
        replies.append(report(*titles, summary="x" * 2000))
        cursor = (await feed.read(cursor)).cursor
    replies.append(report())
    await feed.read(cursor)
    reported = turns[-1][1]["reported"]
    assert len(reported) == 30 and reported[0]["title"] == "1-0"
    assert {len(item["summary"]) for item in reported} == {300}


async def test_stop_after_counts_findings(local):
    bind, turns, replies = local
    feed = bind().build(AgentConfig(task=TASK, stop_after_events=3))
    replies.extend([report("One", "Two"), report("Three", "Four")])
    first = await feed.read(None)
    assert not first.done and {e.name for e in first.events.values()} == {
        "agent.reported"
    }
    last = await feed.read(first.cursor)
    assert [turn[1]["remaining"] for turn in turns] == [3, 1]
    assert last.done and list(last.events) == ["3"]
    event = last.events["3"]
    assert (event.name, event.payload.title, event.payload.reason) == (
        "agent.finished",
        "Three",
        "count",
    )
    # Once is a count of one, and wakes the agent once.
    replies.append(report("Open"))
    once = await bind().build(AgentConfig(task=TASK, stop_after_events=1)).read(None)
    assert once.done and [e.name for e in once.events.values()] == ["agent.finished"]


async def test_stop_when_needs_the_agent_to_say_so(local):
    bind, turns, replies = local
    feed = bind().build(AgentConfig(task=TASK, stop_when="The storm has passed."))
    replies.extend([report("Storm"), report(finished=True, outcome="Skies are clear.")])
    first = await feed.read(None)
    assert not first.done and "The storm has passed." in turns[0][0]
    last = await feed.read(first.cursor)
    [event] = last.events.values()
    assert last.done and event.payload.reason == "condition"
    assert event.payload.summary == "Skies are clear."

    # Without a condition, an eager agent cannot end the feed.
    replies.append(report("Storm", finished=True))
    assert not (await bind().build(AgentConfig(task=TASK)).read(None)).done


async def test_until_ends_without_asking_the_model(local):
    bind, turns, replies = local
    config = AgentConfig(task=TASK, until="in 1h")
    assert AgentConfig.model_validate(config.model_dump()) == config
    replies.append(report())
    assert not (await bind().build(config).read(None)).done
    past = (datetime.now(UTC) - timedelta(minutes=1)).isoformat()
    ended = await bind().build(AgentConfig(task=TASK, until=past)).read(None)
    [event] = ended.events.values()
    assert ended.done and event.payload.reason == "expired" and len(turns) == 1
    with pytest.raises(ValueError):
        AgentConfig(task=TASK, until="someday")


@pytest.mark.parametrize("worker", [False, True])
async def test_finished_feed_turns_itself_off(tmp_path, local, worker):
    bind, _, replies = local
    kind = bind()
    path = tmp_path / "agents.db"
    server = create_server(path, feed_types=[kind], scheduler="local")
    replies.append(report("Open") if not worker else report())
    async with asyncio.timeout(10), Client(server) as client:
        await client.call_tool(
            "create_agent_feed", {"name": "cfp", "task": TASK, "stop_after_events": 1}
        )
        while True:
            detail = await server.get_feed("cfp")
            if detail.status == "completed" or (
                detail.check and detail.check.status == "ok"
            ):
                break
            await asyncio.sleep(0.01)
        # Changing how it ends keeps the agent's memory.
        if worker:
            position = server._broker.store.position(server._broker.store.get("cfp"))
            await client.call_tool(
                "update_feed", {"name": "cfp", "config": {"until": "in 30d"}}
            )
            assert position == server._broker.store.position(
                server._broker.store.get("cfp")
            )
    store = SQLiteStore(path)
    if worker:
        feed = store.get("cfp")
        store.schedule_polls([(feed, 3600)])
        replies.append(report("Open"))
        assert await check(store, feed, store.position(feed), feed_types=[kind])
        assert store.registered_polls() == []
    feed = store.get("cfp")
    assert feed.completed_at and not store.due_polls(9e9, limit=5)
    [event] = store.history("cfp", now=datetime.now(UTC)).events
    assert event.data.type == "agent.finished"
    # It leaves with its last event, like a completed clock.
    store.tick(datetime.now(UTC) + timedelta(days=2))
    assert store.list_feeds() == []


async def test_agent_uses_operator_tools(local):
    bind, _, replies = local
    calls = []

    def radar() -> str:
        """Read the radar."""
        calls.append(1)
        return "Storm approaching."

    replies.extend(["radar", report("Storm")])
    feed = bind(tools=[radar]).build(AgentConfig(task=TASK))
    assert len((await feed.read(None)).events) == 1 and calls


@pytest.mark.parametrize(
    ("reply", "settings", "message"),
    [
        (report(problem="Search is down."), {}, "reported a problem: Search is down"),
        (2.0, {"timeout": 0.05}, "ran out of time"),
        ("radar", {"max_turns": 1}, "used all its turns"),
        (RuntimeError("sk-secret"), {}, "The model or a tool failed"),
    ],
)
async def test_agent_failures_are_explained_without_provider_details(
    local, reply, settings, message
):
    def radar() -> str:
        """Read the radar."""
        return "Clear."

    bind, _, replies = local
    replies.append(reply)
    feed = bind(tools=[radar], **settings).build(AgentConfig(task=TASK))
    with pytest.raises(FeedError, match=message) as error:
        await feed.read(None)
    assert "sk-secret" not in str(error.value)


async def test_agent_delivers_over_mcp_and_shows_errors(tmp_path, local):
    bind, _, replies = local
    kind = bind()
    path = tmp_path / "agents.db"
    server = create_server(path, feed_types=[kind], scheduler="local")
    replies.append(report("Storm watch"))
    async with asyncio.timeout(10), Client(server) as client:
        tools = {tool.name: tool for tool in await client.list_tools()}
        assert "shortest interval is 15m" in tools["create_agent_feed"].description
        with pytest.raises(Exception, match="at most every 15m"):
            await client.call_tool(
                "create_agent_feed", {"name": "fast", "task": TASK, "every": "1m"}
            )
        await client.call_tool("create_agent_feed", {"name": "storms", "task": TASK})
        while not (events := (await server.list_events("storms")).events):
            await asyncio.sleep(0.01)
        assert events[0].data.type == "agent.reported"
        assert events[0].data.payload["title"] == "Storm watch"

    # The same check in a Dagster worker, starting from the saved memory.
    store = SQLiteStore(path)
    [feed] = store.list_feeds()
    store.schedule_polls([(feed, 3600)])
    replies.append(report(problem="Search is down."))
    assert not await check(store, feed, store.position(feed), feed_types=[kind])
    status = store.poll_status(feed)
    assert (
        status
        and status.status == "retrying"
        and "Search is down" in (status.error or "")
    )
    replies.append(report("Flood"))
    assert await check(store, feed, store.position(feed), feed_types=[kind])
    status = store.poll_status(feed)
    assert status and status.status == "ok" and status.error is None
    history = store.history("storms", now=datetime.now(UTC) + timedelta(seconds=1))
    assert [e.data.payload["title"] for e in history.events] == ["Storm watch", "Flood"]


def test_operator_policy(local):
    bind, _, _ = local
    for bad in (
        {"generator": None},
        {"allow_external": None},
        {"fallbacks": {"local": "remote"}},
        {"timeout": 901},
        {"max_turns": 0},
        {"min_every": "5s"},
    ):
        with pytest.raises(ValueError):
            bind(**bad)
    with pytest.raises(ValueError, match="provider:model"):
        web_agent_feed_type("gpt")
    source = web_agent_feed_type("openai:gpt-4o").build(AgentConfig(task=TASK))
    assert isinstance(source, Feed) and source.timeout > 40


async def test_agent_guide_example(tmp_path, local):
    bind, _, _ = local
    page = Path(__file__).resolve().parents[1] / "docs/catalog/agent.mdx"
    [body] = re.findall(
        r"```json create_agent_feed\n(.*?)```", page.read_text(), re.DOTALL
    )
    server = create_server(
        tmp_path / "guide.db", feed_types=[bind()], scheduler="local"
    )
    async with Client(server) as client:
        result = await client.call_tool(
            "create_agent_feed", json.loads(body) | {"preview": True}
        )
    assert set(result.structured_content["events"]) == {
        "agent.reported",
        "agent.finished",
    }


def test_missing_extra_is_explained(monkeypatch):
    monkeypatch.setitem(sys.modules, "dagster_ai", None)
    with pytest.raises(ValueError, match=r"croncierge\[ai\]"):
        web_agent_feed_type("openai:gpt-4o")


def test_cli_passes_only_the_matching_key_to_workers(monkeypatch, capsys):
    seen = {}

    class Fake:
        def __init__(self, *args, **kwargs):
            seen.update(kwargs)

        def run(self, **kwargs):
            pass

    monkeypatch.setattr(cli, "Croncierge", Fake)
    monkeypatch.setenv("OPENAI_API_KEY", "other")
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    model = "anthropic:claude-sonnet-5-6"
    monkeypatch.setattr(sys, "argv", ["croncierge", "--agent-model", model])
    with pytest.raises(SystemExit):
        cli.main()
    assert "ANTHROPIC_API_KEY" in capsys.readouterr().err
    monkeypatch.setenv("ANTHROPIC_API_KEY", "key")
    cli.main()
    assert seen["agent_model"] == model
    assert seen["dagster_env"] == {"ANTHROPIC_API_KEY": "key"}
