"""Say at once that a monitor's model has no API key."""

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError

from croncierge import AgentMonitors, Croncierge, DecisionMonitors
from croncierge._ai import installed

pytestmark = pytest.mark.skipif(not installed(), reason="needs Dagster AI")

AGENT = {"name": "cfp", "task": "Find it", "model": "anthropic:claude-haiku-5-5"}
PAGE = {"name": "page", "url": "https://example.com"}
QUESTION = {"question": "Is it down?", "model": "openai:gpt-6-luna"}


@pytest.fixture(autouse=True)
def no_keys(monkeypatch):
    for provider in ("ANTHROPIC", "OPENAI", "TYPESAFE"):
        monkeypatch.delenv(f"{provider}_API_KEY", raising=False)


def connect(path, scheduler="local", **ai):
    plugins = [AgentMonitors(**ai), DecisionMonitors(**ai)]
    return Client(Croncierge(path, plugins=plugins, scheduler=scheduler))


async def names(client, kind):
    result = await client.call_tool(f"list_{kind}_monitors", {})
    return [each["name"] for each in result.structured_content["result"]]


@pytest.mark.parametrize(
    ("kind", "request_", "key"),
    [
        ("agent", AGENT, "ANTHROPIC_API_KEY"),
        ("agent", AGENT | {"preview": True}, "ANTHROPIC_API_KEY"),
        ("decision", PAGE | QUESTION, "OPENAI_API_KEY"),
    ],
)
async def test_a_monitor_without_a_key_is_refused(
    tmp_path, monkeypatch, kind, request_, key
):
    async with connect(tmp_path / "b.db") as client:
        with pytest.raises(ToolError, match=f"Set {key} .*Nothing was saved"):
            await client.call_tool(f"create_{kind}_monitor", request_)
        assert await names(client, kind) == []
        monkeypatch.setenv(key, "value")
        await client.call_tool(f"create_{kind}_monitor", request_)


async def test_a_new_model_needs_its_key_too(tmp_path, monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "value")
    async with connect(tmp_path / "b.db") as client:
        await client.call_tool("create_agent_monitor", AGENT)
        change = {"name": "cfp", "config": {"model": "openai:gpt-6-luna"}}
        with pytest.raises(ToolError, match="Set OPENAI_API_KEY"):
            await client.call_tool("update_agent_monitor", change)
        await client.call_tool("update_agent_monitor", {"name": "cfp", "paused": True})


async def test_the_default_model_needs_a_key_only_for_a_question(tmp_path):
    dagster_ai = pytest.importorskip("dagster_ai")
    ai = dagster_ai.AI(decision_model="openai:gpt-6-luna", allow_external=True)
    async with connect(tmp_path / "b.db", ai=ai) as client:
        with pytest.raises(ToolError, match="Set OPENAI_API_KEY"):
            await client.call_tool(
                "create_decision_monitor", PAGE | {"question": "Is it down?"}
            )
        await client.call_tool("create_decision_monitor", PAGE | {"links": "/blog/"})
        assert await names(client, "decision") == ["page"]


async def test_keys_can_be_on_another_dagster(tmp_path):
    async with connect(tmp_path / "b.db", scheduler="dagster") as client:
        await client.call_tool("create_agent_monitor", AGENT)
        assert await names(client, "agent") == ["cfp"]
