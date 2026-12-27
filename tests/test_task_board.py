"""The task board, used the way agents use it."""

import ast
import asyncio
import sys
from datetime import timedelta
from pathlib import Path

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import EventsClientExtension, list_events, poll_events_mcp
from test_amenities import call, store, until  # noqa: F401
from test_postgres import dsn  # noqa: F401

import croncierge
from croncierge import FEED_EVENT, Croncierge, amenities, task_board
from croncierge.cli import main


@pytest.fixture
def clock(monkeypatch):
    """Move the amenity clock forward without waiting for a lease."""

    class Clock(amenities.datetime):
        ahead = timedelta()

        @classmethod
        def now(cls, tz=None):
            return super().now(tz) + cls.ahead

    monkeypatch.setattr(amenities, "datetime", Clock)
    return Clock


@pytest.fixture
async def client(store, clock):  # noqa: F811
    server = Croncierge(store=store(), catalog=False, scheduler="local")
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        yield client


async def advance(client, clock, minutes):
    clock.ahead += timedelta(minutes=minutes)
    client.transport.server._broker.timer.changed.set()


class Agent:
    """One subscription to feed.event, as {"agent": name} plus any boards."""

    def __init__(self, client, name, *boards):
        self.client, self.name, self.cursor = client, name, None
        self.filters = {"agent": name} | ({"feeds": list(boards)} if boards else {})

    async def hears(self):
        batch = await poll_events_mcp(
            self.client, FEED_EVENT, self.filters, cursor=self.cursor
        )
        self.cursor = batch.cursor
        return [event.data["type"] for event in batch.events]

    async def waits_for(self, *types):
        return await until(self.hears, list(types))


async def agents(client):
    lead = Agent(client, "lead")
    fixer = Agent(client, "fixer", "reviews")
    rival = Agent(client, "rival", "reviews")
    for agent in (lead, fixer, rival):
        await agent.hears()
    return lead, fixer, rival


async def create(client, **options):
    return await call(
        client, "create_task", board="reviews", title="Review", from_="lead", **options
    )


async def claim(client, task, name, **options):
    return await call(
        client, "claim_task", task_id=task["task_id"], from_=name, **options
    )


async def finish(client, task, name, result="Done", **options):
    return await call(
        client,
        "finish_task",
        task_id=task["task_id"],
        from_=name,
        result=result,
        **options,
    )


async def test_one_agent_gets_the_task_and_the_creator_hears_the_result(client):
    lead, fixer, rival = await agents(client)
    task = await create(client, details="Check the retry fix.")
    assert await lead.hears() == []
    assert await fixer.hears() == await rival.hears() == ["task.available"]

    claims = await asyncio.gather(
        *(claim(client, task, name) for name in ["fixer", "rival"] * 5),
        return_exceptions=True,
    )
    winners = {c["holder"] for c in claims if not isinstance(c, BaseException)}
    assert len(winners) == 1
    refused = [str(c) for c in claims if isinstance(c, BaseException)]
    assert len(refused) == 5
    assert all("holds this task until" in reason for reason in refused)

    done = await finish(client, task, winners.pop(), "Approved.")
    assert (done["state"], done["result"], done["lease_until"]) == (
        "done",
        "Approved.",
        None,
    )
    assert await lead.hears() == ["task.finished"]
    assert await fixer.hears() == await rival.hears() == []
    with pytest.raises(ToolError, match="already done"):
        await claim(client, task, "rival")


async def test_the_holder_is_warned_and_then_the_task_is_offered_again(client, clock):
    lead, fixer, rival = await agents(client)
    task = await create(client)
    await claim(client, task, "fixer")
    await fixer.waits_for("task.available")
    await rival.waits_for("task.available")

    await advance(client, clock, 25.1)
    await fixer.waits_for("task.lease_ending")
    assert await rival.hears() == []

    await advance(client, clock, 5)
    await rival.waits_for("task.available")
    await fixer.waits_for("task.available")
    (offered,) = await call(client, "list_tasks", state="open")
    assert (offered["holder"], offered["lease_until"]) == ("fixer", None)
    assert await lead.hears() == []


@pytest.mark.parametrize("tool", ["claim_task", "update_task"])
async def test_renewing_or_reporting_progress_restarts_the_lease(client, clock, tool):
    _, fixer, rival = await agents(client)
    task = await create(client)
    await claim(client, task, "fixer", lease_minutes=60)
    await advance(client, clock, 40)
    text = {"text": "Halfway"} if tool == "update_task" else {}
    renewed = await call(client, tool, task_id=task["task_id"], from_="fixer", **text)
    # Without another length, the one chosen first applies.
    assert renewed["lease_minutes"] == 60
    assert [note["text"] for note in renewed["progress"]] == list(text.values())
    await advance(client, clock, 40)
    await call(client, "create_task", board="reviews", title="Next", from_="lead")
    assert await fixer.hears() == await rival.hears() == ["task.available"] * 2


async def test_a_busy_agent_can_finish_late_unless_another_has_the_task(client, clock):
    lead, *_ = await agents(client)
    late, lost = await create(client), await create(client)
    for task in (late, lost):
        await claim(client, task, "fixer")
    await advance(client, clock, 31)
    await until(lambda: call(client, "list_tasks", state="claimed"), [])

    with pytest.raises(ToolError, match="Claim this task first"):
        await finish(client, late, "rival")
    assert (await finish(client, late, "fixer"))["state"] == "done"

    await claim(client, lost, "rival")
    with pytest.raises(ToolError, match="rival holds this task"):
        await finish(client, lost, "fixer")
    with pytest.raises(ToolError, match="rival holds this task"):
        await call(
            client, "update_task", task_id=lost["task_id"], from_="fixer", text="Hi"
        )
    await finish(client, lost, "rival")
    assert await lead.hears() == ["task.finished"] * 2


async def test_a_task_can_be_given_back(client, clock):
    lead, fixer, rival = await agents(client)
    task = await create(client)
    await claim(client, task, "fixer")
    await fixer.hears(), await rival.hears()
    back = await finish(client, task, "fixer", "I can't reach CI.", release=True)
    assert (back["state"], back["holder"]) == ("open", None)
    assert back["progress"][-1]["text"] == "I can't reach CI."
    assert await rival.hears() == ["task.available"]
    assert await fixer.hears() == await lead.hears() == []
    # The old lease can't end a claim made after it.
    await advance(client, clock, 20)
    await claim(client, task, "rival")
    await advance(client, clock, 11)
    await call(client, "create_task", board="reviews", title="Next", from_="lead")
    assert await rival.hears() == ["task.available"]


async def test_the_creator_can_cancel(client):
    lead, fixer, _ = await agents(client)
    task, unclaimed = await create(client), await create(client)
    await claim(client, task, "fixer")
    await fixer.hears()
    with pytest.raises(ToolError, match="Only the agent that holds"):
        await finish(client, task, "lead", release=True)
    assert (await finish(client, task, "lead", "Not needed"))["state"] == "cancelled"
    assert await fixer.hears() == ["task.finished"]
    await finish(client, unclaimed, "lead", "Not needed")
    assert await fixer.hears() == await lead.hears() == []


async def test_a_task_can_be_for_named_agents(client):
    _, fixer, rival = await agents(client)
    elsewhere = Agent(client, "elsewhere")
    await elsewhere.hears()
    task = await create(client, to=["fixer", "elsewhere"])
    assert await fixer.hears() == await elsewhere.hears() == ["task.available"]
    assert await rival.hears() == []
    with pytest.raises(ToolError, match="for fixer, elsewhere"):
        await claim(client, task, "rival")


async def test_events_advertise_their_filters(client):
    offered = {event.name: event for event in await list_events(client)}
    for name in ("task.available", "task.lease_ending", "task.finished"):
        assert set(offered[name].input_schema["properties"]) == {"board", "agent"}
    filters = {"board": "reviews", "agent": "fixer"}
    cursor = (await poll_events_mcp(client, "task.available", filters)).cursor
    task = await create(client)
    await create(client, to=["rival"])
    await call(client, "create_task", board="other", title="No", from_="lead")
    batch = await poll_events_mcp(client, "task.available", filters, cursor=cursor)
    assert [event.data["task_id"] for event in batch.events] == [task["task_id"]]


async def test_listing_and_deleting_a_board(client):
    tasks = [await create(client) for _ in range(3)]
    other = await call(client, "create_task", board="other", title="B", from_="lead")
    await claim(client, tasks[1], "fixer")
    await claim(client, tasks[2], "fixer")
    await finish(client, tasks[2], "fixer")

    async def ids(**options):
        found = await call(client, "list_tasks", **options)
        return [task["task_id"] for task in found]

    first, second, third = (task["task_id"] for task in tasks)
    assert await ids() == [first, second, other["task_id"]]
    assert await ids(board="reviews") == [first, second]
    assert await ids(board="reviews", limit=1, offset=1) == [second]
    assert await ids(state="done") == [third]
    assert await call(client, "delete_feed", name="reviews") is True
    assert await ids() == [other["task_id"]]


def test_the_task_board_uses_only_the_public_api():
    tree = ast.parse(Path(task_board.__code__.co_filename).read_text())
    imported = {
        name.name
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.level
        for name in node.names
    }
    assert imported == {"Amenity", "Transaction", "Addressed", "Sender"}
    assert imported <= set(croncierge.__all__)
    private = {
        node.attr
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute) and node.attr.startswith("_")
    }
    assert private == set()


def test_the_command_line_can_turn_it_off(tmp_path, monkeypatch, capsys):
    servers = []
    monkeypatch.setattr(Croncierge, "run", lambda self, **_: servers.append(self))
    for flags in ([], ["--disable", "tasks"]):
        path = str(tmp_path / f"{len(flags)}.db")
        monkeypatch.setattr(sys, "argv", ["croncierge", "--db", path, *flags])
        main()
    assert ["tasks" in server._broker.amenities for server in servers] == [True, False]
    monkeypatch.setattr(sys, "argv", ["croncierge", "--disable", "nope"])
    with pytest.raises(SystemExit):
        main()
    assert "invalid choice: 'nope'" in capsys.readouterr().err


async def test_replacing_the_built_in_board_changes_the_default_lease(tmp_path):
    server = Croncierge(
        tmp_path / "broker.db",
        disable=["tasks"],
        amenities=[task_board(lease_minutes=60)],
    )
    async with Client(server) as client:
        created = await client.call_tool(
            "create_task", {"board": "tests", "title": "Fix it", "from": "planner"}
        )
        claimed = await client.call_tool(
            "claim_task",
            {"task_id": created.structured_content["task_id"], "from": "fixer"},
        )
        assert claimed.structured_content["lease_minutes"] == 60
