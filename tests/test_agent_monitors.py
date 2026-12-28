"""Run scheduled agents through the real Dagster AI loop with a local model."""

import asyncio
import json
import re
from collections import deque
from datetime import UTC, datetime, timedelta
from importlib import import_module
from pathlib import Path

import pytest
from fastmcp import Client
from support import build_server, sent

from croncierge import Monitor, MonitorError, SQLiteStore, create_server
from croncierge._ai import PROVIDER_KEYS
from croncierge._producers import check
from croncierge.agent_monitors import AgentMonitorConfig, agent_monitor_type
from croncierge.definitions import Definition

TASK = "Tell me about storms near Seattle."


def agent(**settings):
    return AgentMonitorConfig(**{"model": "local"} | settings)


def test_agent_configuration():
    assert agent(task=TASK).every == "1h"
    for bad in ({"task": " "}, {"tools": []}, {"model": " "}, {"every": "5s"}):
        with pytest.raises(ValueError):
            agent(**{"task": TASK} | bad)
    with pytest.raises(ValueError, match="model"):
        AgentMonitorConfig.model_validate({"task": TASK})


@pytest.fixture
def local(monkeypatch):
    sdk = pytest.importorskip("dagster_ai")
    models = pytest.importorskip("pydantic_ai.models")
    function = pytest.importorskip("pydantic_ai.models.function")
    messages = pytest.importorskip("pydantic_ai.messages")

    class Local(sdk.AI):
        def adapters(self):
            return {
                "local": sdk.StructuredGenerator("test"),
                "other": sdk.StructuredGenerator("test-other"),
            }

    def radar() -> str:
        """Read the radar."""
        return "Storm approaching."

    # Stand in for the provider's web search.
    monkeypatch.setattr("dagster_ai.tools.WEB", [radar])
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
        if model in ("test", "test-other"):
            return function.FunctionModel(complete)
        return infer(model, *args, **kwargs)

    monkeypatch.setattr(models, "infer_model", fake)

    def bind(*, max_turns=None, min_every=None, **settings):
        ai = Local(**{"generator": "local", "allow_external": True} | settings)
        return agent_monitor_type(ai, max_turns=max_turns, min_every=min_every)

    return bind, turns, replies


def report(*titles, problem="", summary="Details.", existing=(), **extra):
    def items(titles):
        return [
            {"title": t, "summary": summary, "url": "https://example.com/storm"}
            for t in titles
        ]

    return {
        "findings": items(titles),
        "existing": items(existing),
        "problem": problem,
        **extra,
    }


async def test_agent_remembers_what_it_reported(local):
    bind, turns, replies = local
    feed = bind().build(agent(task=TASK))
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


async def test_what_existed_before_the_monitor_is_remembered_and_not_sent(local):
    bind, turns, replies = local
    feed = bind().build(agent(task="Tell me about new FastMCP releases.", stop_n=1))
    replies.extend([report(existing=["4.2.11", "4.2.10"]), report("4.2.11", "4.2.12")])

    first = await feed.read(None)
    assert not first.events and not first.done
    instructions, context = turns[0]
    assert "only what appeared after `started` is new" in instructions
    started = context["started"]
    assert datetime.fromisoformat(started) == datetime.fromisoformat(context["now"])
    assert context["previous_check"] is None

    later = await feed.read(first.cursor)
    _, context = turns[1]
    assert context["started"] == started == context["previous_check"]
    assert [item["title"] for item in context["reported"]] == ["4.2.11", "4.2.10"]
    # An old release can't come back as news or use up the count.
    assert context["remaining"] == 1 and later.done
    assert {key: e.payload.title for key, e in later.events.items()} == {"1": "4.2.12"}


async def test_memory_saved_without_a_start_counts_from_its_last_check(local):
    bind, turns, replies = local
    checked = "2026-12-28T01:15:14Z"
    replies.append(report())
    await (
        bind()
        .build(agent(task=TASK))
        .read(json.dumps({"checked": checked, "sequence": 1, "reported": []}))
    )
    assert turns[0][1]["started"] == checked


async def test_agent_memory_is_bounded(local):
    bind, turns, replies = local
    feed = bind().build(agent(task=TASK))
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
    feed = bind().build(agent(task=TASK, stop_n=3))
    replies.extend([report("One", "Two"), report("Three", "Four")])
    first = await feed.read(None)
    assert not first.done and {e.name for e in first.events.values()} == {
        "monitor.reported"
    }
    last = await feed.read(first.cursor)
    assert [turn[1]["remaining"] for turn in turns] == [3, 1]
    assert last.done and list(last.events) == ["3"]
    event = last.events["3"]
    assert (event.name, event.payload.title, event.payload.reason) == (
        "monitor.finished",
        "Three",
        "count",
    )
    # Once is a count of one, and wakes the agent once.
    replies.append(report("Open"))
    once = await bind().build(agent(task=TASK, stop_n=1)).read(None)
    assert once.done and [e.name for e in once.events.values()] == ["monitor.finished"]


async def test_stop_when_needs_the_agent_to_say_so(local):
    bind, turns, replies = local
    feed = bind().build(agent(task=TASK, stop_when="The storm has passed."))
    replies.extend([report("Storm"), report(finished=True, outcome="Skies are clear.")])
    first = await feed.read(None)
    assert not first.done and "The storm has passed." in turns[0][0]
    last = await feed.read(first.cursor)
    [event] = last.events.values()
    assert last.done and event.payload.reason == "condition"
    assert event.payload.summary == "Skies are clear."

    # Without a condition, an eager agent cannot end the feed.
    replies.append(report("Storm", finished=True))
    assert not (await bind().build(agent(task=TASK)).read(None)).done


async def test_until_ends_without_asking_the_model(local):
    bind, turns, replies = local
    config = agent(task=TASK, stop_at="in 1h")
    assert AgentMonitorConfig.model_validate(config.model_dump()) == config
    replies.append(report())
    assert not (await bind().build(config).read(None)).done
    past = (datetime.now(UTC) - timedelta(minutes=1)).isoformat()
    ended = await bind().build(agent(task=TASK, stop_at=past)).read(None)
    [event] = ended.events.values()
    assert ended.done and event.payload.reason == "expired" and len(turns) == 1
    with pytest.raises(ValueError):
        agent(task=TASK, stop_at="someday")


@pytest.mark.parametrize("worker", [False, True])
async def test_finished_feed_turns_itself_off(tmp_path, local, worker):
    bind, _, replies = local
    kind = bind()
    path = tmp_path / "agents.db"
    server = build_server(path, types=[kind], scheduler="local")
    replies.append(report("Open") if not worker else report())
    async with asyncio.timeout(10), Client(server) as client:
        await client.call_tool(
            "create_agent_monitor", {"name": "cfp", "task": TASK, "stop_n": 1}
        )
        while True:
            detail = await server.get_monitor("cfp")
            if detail.status == "completed" or (
                detail.check and detail.check.status == "ok"
            ):
                break
            await asyncio.sleep(0.01)
        found = (await server.list_events("web-monitors", "cfp")).events
    store = SQLiteStore(path)
    if worker:
        # Changing how it ends keeps the agent's memory. The server is closed, so
        # its own check can't take the reply meant for the worker.
        position = store.position(store.get("cfp"))
        await server.update_monitor("cfp", config={"stop_at": "in 30d"})
        assert position == store.position(store.get("cfp"))
        feed = store.get("cfp")
        store.schedule_polls([(feed, 3600)])
        replies.append(report("Open"))
        assert await check(store, feed, store.position(feed), monitor_types=[kind])
        assert store.registered_polls() == []
    feed = store.get("cfp")
    assert feed.completed_at and not store.due_polls(9e9, limit=5)
    [event] = sent(store) if worker else found
    assert event.data.type == "monitor.finished"
    # It leaves after a day, like a completed clock.
    store.tick(datetime.now(UTC) + timedelta(days=2))
    assert store.list_feeds() == []


async def test_each_feed_uses_its_own_model_and_settings(local, monkeypatch):
    bind, turns, replies = local
    models = import_module("pydantic_ai.models")
    used, infer = [], models.infer_model
    monkeypatch.setattr(
        models,
        "infer_model",
        lambda model, *args, **kwargs: used.append(model) or infer(model),
    )
    kind = bind()
    for model in ("local", "other"):
        replies.append(report())
        await kind.build(agent(task=TASK, model=model)).read(None)
    assert [m for m in used if isinstance(m, str)] == ["test", "test-other"]

    # Context is data, and an agent without the web has no tools.
    replies.extend([report(), "radar"])
    config = agent(task=TASK, context={"home": "Ballard"}, web=False)
    feed = kind.build(config)
    await feed.read(None)
    assert turns[-1][1]["background"] == {"home": "Ballard"}
    assert "Ballard" not in turns[-1][0]
    with pytest.raises(MonitorError):
        await feed.read(None)
    replies.extend(["radar", report("Storm")])
    assert len((await kind.build(agent(task=TASK)).read(None)).events) == 1


def test_operator_can_set_a_default_and_limit_models(local):
    bind, _, _ = local
    kind = bind(allowed_models=["local"])
    assert kind.config_model(task=TASK).model == "local"
    with pytest.raises(ValueError, match="denied"):
        kind.build(agent(task=TASK, model="other"))
    assert "model" in bind(generator=None).config_model.model_json_schema()["required"]


@pytest.mark.parametrize(
    ("reply", "settings", "config", "message"),
    [
        (
            report(problem="Search is down."),
            {},
            {},
            "reported a problem: Search is down",
        ),
        (2.0, {"timeout": 0.05}, {}, "Dagster AI: temporary prompt failure"),
        ("radar", {"max_turns": 1}, {}, "Dagster AI: prompt turn or tool limit"),
        (RuntimeError("sk-secret"), {}, {}, "Dagster AI: prompt model or tool failed"),
    ],
)
async def test_agent_failures_are_explained_without_provider_details(
    local, reply, settings, config, message
):
    bind, _, replies = local
    replies.append(reply)
    feed = bind(**settings).build(agent(task=TASK, **config))
    with pytest.raises(MonitorError, match=message) as error:
        await feed.read(None)
    assert "sk-secret" not in str(error.value)


async def test_agent_delivers_over_mcp_and_shows_errors(tmp_path, local):
    bind, _, replies = local
    kind = bind(min_every="15m")
    path = tmp_path / "agents.db"
    server = build_server(path, types=[kind], scheduler="local")
    replies.append(report("Storm watch"))
    async with asyncio.timeout(10), Client(server) as client:
        tools = {tool.name: tool for tool in await client.list_tools()}
        assert "shortest interval is 15m" in tools["create_agent_monitor"].description
        with pytest.raises(Exception, match="at most every 15m"):
            await client.call_tool(
                "create_agent_monitor", {"name": "fast", "task": TASK, "every": "1m"}
            )
        await client.call_tool("create_agent_monitor", {"name": "storms", "task": TASK})
        while not (
            events := (await server.list_events("web-monitors", "storms")).events
        ):
            await asyncio.sleep(0.01)
        assert events[0].data.type == "monitor.reported"
        assert events[0].data.payload["title"] == "Storm watch"

    # The same check in a Dagster worker, starting from the saved memory.
    store = SQLiteStore(path)
    [feed] = store.list_feeds()
    store.schedule_polls([(feed, 3600)])
    replies.append(report(problem="Search is down."))
    assert not await check(store, feed, store.position(feed), monitor_types=[kind])
    status = store.poll_status(feed)
    assert (
        status
        and status.status == "retrying"
        and "Search is down" in (status.error or "")
    )
    replies.append(report("Flood"))
    assert await check(store, feed, store.position(feed), monitor_types=[kind])
    status = store.poll_status(feed)
    assert status and status.status == "ok" and status.error is None
    assert [event.data.payload["title"] for event in sent(store)] == ["Flood"]


def test_operator_policy(local):
    bind, _, _ = local
    with pytest.raises(ValueError):
        bind(min_every="5s")
    # Everything else is up to Dagster AI and whoever sets it up.
    for allowed in (
        {"allow_external": None},
        {"fallbacks": {"decide": "remote"}},
        {"timeout": 3600},
    ):
        assert bind(**allowed).build(agent(task=TASK, every="1m"))
    # Without a client, any provider the server has a key for works.
    kind = agent_monitor_type()
    source = kind.build(agent(task=TASK, model="openai:gpt-4o"))
    assert isinstance(source, Monitor) and source.timeout > 40
    with pytest.raises(ValueError, match="provider:model"):
        kind.build(agent(task=TASK, model="gpt"))


async def test_only_the_operator_sets_turns(local):
    bind, turns, replies = local
    for operator, used in ((None, 8), (3, 3), (15, 15)):
        kind = bind(max_turns=operator)
        with pytest.raises(ValueError, match="max_turns"):
            kind.config_model(task=TASK, max_turns=12)
        feed = kind.build(kind.config_model(task=TASK))
        turns.clear()
        replies.extend(["radar"] * used)
        with pytest.raises(MonitorError, match="turn or tool limit"):
            await feed.read(None)
        assert len(turns) == used


async def test_agent_guide_example(tmp_path, local):
    bind, _, _ = local
    page = Path(__file__).resolve().parents[1] / "docs/monitors/agent.mdx"
    [body] = re.findall(
        r"```json create_agent_monitor\n(.*?)```", page.read_text(), re.DOTALL
    )
    server = build_server(tmp_path / "guide.db", types=[bind()], scheduler="local")
    async with Client(server) as client:
        result = await client.call_tool(
            "create_agent_monitor", json.loads(body) | {"preview": True}
        )
    assert set(result.structured_content["events"]) == {
        "monitor.reported",
        "monitor.finished",
    }


async def test_dagster_ai_offers_agent_monitors(tmp_path, local, monkeypatch):
    async def tools(name, **settings):
        server = create_server(tmp_path / name, scheduler="local", **settings)
        async with Client(server) as client:
            return {tool.name: tool for tool in await client.list_tools()}

    offered = await tools("on.db")
    assert "model" in offered["create_agent_monitor"].input_schema["required"]
    assert "create_agent_monitor" not in await tools("off.db", plugins=[])
    monkeypatch.setattr("croncierge.web_monitors.installed", lambda: False)
    assert "create_agent_monitor" not in await tools("plain.db")


async def test_saved_question_explains_the_replacement(tmp_path, local):
    path = tmp_path / "old.db"
    config = {"url": "https://example.com/", "question": "Is it open?", "every": "5m"}
    SQLiteStore(path).create(Definition(name="old", type="ai", config=config))
    async with Client(create_server(path, scheduler="local")) as client:
        result = await client.call_tool("get_monitor", {"name": "old"})
        assert result.structured_content["status"] == "unavailable"
        assert "create_decision_monitor" in result.structured_content["error"]
        assert await client.call_tool("delete_monitor", {"name": "old"})


@pytest.mark.parametrize("extra", [False, True])
def test_embedded_workers_get_provider_keys_only_with_dagster_ai(
    tmp_path, monkeypatch, extra
):
    monkeypatch.setattr("croncierge._ai.installed", lambda: extra)
    for key in PROVIDER_KEYS:
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "key")
    monkeypatch.setenv("OPENAI_API_KEY", "ambient")

    def workers(name, **settings):
        server = create_server(tmp_path / name, **settings)
        assert server._broker.embedded
        env = server._broker.embedded._environment()
        return {key: env[key] for key in PROVIDER_KEYS if key in env}

    found = {"ANTHROPIC_API_KEY": "key", "OPENAI_API_KEY": "ambient"} if extra else {}
    assert workers("default.db") == found
    chosen = {"OPENAI_API_KEY": "chosen"}
    assert workers("own.db", dagster_env=chosen) == found | chosen
    assert workers("off.db", plugins=[]) == {}
