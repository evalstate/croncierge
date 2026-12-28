"""The task board, used the way agents use it."""

import ast
import asyncio
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import EventsClientExtension, list_events, poll_events_mcp
from support import build_server
from test_plugins import call, store, until  # noqa: F401
from test_postgres import dsn  # noqa: F401

import croncierge
from croncierge import Croncierge, Tasks, plugins, task_board
from croncierge.cli import main


@pytest.fixture
def clock(monkeypatch):
    """Move the plugin clock forward without waiting for a lease."""

    class Clock(plugins.datetime):
        ahead = timedelta()

        @classmethod
        def now(cls, tz=None):
            return super().now(tz) + cls.ahead

    monkeypatch.setattr(plugins, "datetime", Clock)
    return Clock


@pytest.fixture
async def client(store, clock):  # noqa: F811
    server = build_server(store=store(), monitors=False, scheduler="local")
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        yield client


async def advance(client, clock, minutes):
    clock.ahead += timedelta(minutes=minutes)
    client.transport.server._broker.timer.changed.set()


class Agent:
    """One subscription to tasks, as {"agent": name} plus any boards."""

    def __init__(self, client, name, *boards):
        self.client, self.name, self.cursor = client, name, None
        self.filters = {"agent": name} | ({"boards": list(boards)} if boards else {})

    async def hears(self):
        batch = await poll_events_mcp(
            self.client, "tasks", self.filters, cursor=self.cursor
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
    task = await call(
        client, "create_task", board="reviews", title="Review", from_="lead", **options
    )
    assert task.pop("subscription") == {"name": "tasks", "arguments": {"agent": "lead"}}
    return task


async def claim(client, task, name, **options):
    return await call(
        client, "claim_task", task_id=task["task_id"], from_=name, **options
    )


async def update(client, task, name, text=None, **options):
    return await call(
        client,
        "update_task",
        task_id=task["task_id"],
        from_=name,
        **({} if text is None else {"text": text}),
        **options,
    )


async def listed(client, **options):
    return await call(client, "list_tasks", **options)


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
    task = await create(client, description="Check the retry fix.")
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
    assert (done["status"], done["result"], done["lease_until"]) == (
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
    (offered,) = await call(client, "list_tasks", status="ready")
    assert (offered["holder"], offered["lease_until"]) == (None, None)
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
    assert [note["text"] for note in renewed["updates"]] == list(text.values())
    await advance(client, clock, 40)
    await call(client, "create_task", board="reviews", title="Next", from_="lead")
    assert await fixer.hears() == await rival.hears() == ["task.available"] * 2


async def test_a_busy_agent_can_finish_late_unless_another_has_the_task(client, clock):
    lead, *_ = await agents(client)
    late, lost = await create(client), await create(client)
    for task in (late, lost):
        await claim(client, task, "fixer")
    await advance(client, clock, 31)
    await until(lambda: call(client, "list_tasks", status="in_progress"), [])

    with pytest.raises(ToolError, match="Claim this task first"):
        await finish(client, late, "rival")
    assert (await finish(client, late, "fixer"))["status"] == "done"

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
    back = await finish(client, task, "fixer", "I can't reach CI.", outcome="released")
    assert (back["status"], back["holder"]) == ("ready", None)
    assert back["updates"][-1]["text"] == "I can't reach CI."
    assert await rival.hears() == ["task.available"]
    assert await fixer.hears() == await lead.hears() == []
    # The old lease can't end a claim made after it.
    await advance(client, clock, 20)
    await claim(client, task, "rival")
    await advance(client, clock, 11)
    await call(client, "create_task", board="reviews", title="Next", from_="lead")
    assert await rival.hears() == ["task.available"]


async def test_the_creator_can_cancel_or_finish(client):
    lead, fixer, _ = await agents(client)
    task, unclaimed = await create(client), await create(client)
    await claim(client, task, "fixer")
    await fixer.hears()
    with pytest.raises(ToolError, match="Only lead, who created it, can cancel"):
        await finish(client, task, "fixer", outcome="cancelled")
    gone = await finish(client, task, "lead", "Not needed", outcome="cancelled")
    assert (gone["status"], gone["cancelled"]) == ("done", True)
    assert await fixer.hears() == ["task.finished"]
    done = await finish(client, unclaimed, "lead", "I did it")
    assert (done["status"], done["cancelled"]) == ("done", False)
    assert await fixer.hears() == await lead.hears() == []


async def test_only_the_assignee_can_claim_and_it_comes_back_to_them(client, clock):
    lead, fixer, rival = await agents(client)
    task = await create(client, assignee="fixer")
    assert (task["assignee"], task["holder"]) == ("fixer", None)
    assert (await fixer.hears(), await rival.hears()) == (["task.available"], [])
    with pytest.raises(ToolError, match="assigned to fixer"):
        await claim(client, task, "rival")
    await claim(client, task, "fixer", lease_minutes=6)
    await advance(client, clock, 7)
    await fixer.waits_for("task.available")
    assert await rival.hears() == await lead.hears() == []


async def test_reassigning_moves_the_task_and_tells_the_holder(client, clock):
    _, fixer, rival = await agents(client)
    task = await create(client)
    await claim(client, task, "fixer")
    await fixer.hears(), await rival.hears()
    with pytest.raises(ToolError, match="fixer holds this task"):
        await update(client, task, "rival", "Mine", assignee="rival")
    moved = await update(client, task, "lead", "You know CI", assignee="rival")
    assert (moved["status"], moved["assignee"], moved["holder"]) == (
        "ready",
        "rival",
        None,
    )
    assert await rival.hears() == ["task.available"]
    assert await fixer.hears() == ["task.lease_ending"]
    with pytest.raises(ToolError, match="assigned to rival"):
        await update(client, task, "fixer", "Still going")
    # The assignee can pass it on, and an empty name opens it to anyone.
    await update(client, task, "rival", "Not me", assignee="")
    assert await fixer.hears() == ["task.available"]
    assert (await claim(client, task, "fixer"))["holder"] == "fixer"


async def test_a_task_waits_for_every_task_that_blocks_it(client):
    _, fixer, rival = await agents(client)
    first, second = await create(client), await create(client)
    ids = [first["task_id"], second["task_id"]]
    last = await create(client, blocked_by=ids, assignee="fixer")
    assert last["status"] == "blocked"
    assert [d["status"] for d in last["blocked_by"]] == ["ready", "ready"]
    assert await fixer.hears() == ["task.available"] * 2
    await rival.hears()
    with pytest.raises(ToolError, match="It waits for 'Review', 'Review'"):
        await claim(client, last, "fixer")
    await claim(client, first, "rival")
    await finish(client, first, "rival")
    assert await fixer.hears() == []
    # Finishing the last one wakes the assignee, even if it was the one who did it.
    await claim(client, second, "fixer")
    await finish(client, second, "fixer")
    assert await fixer.hears() == ["task.available"]
    assert await rival.hears() == []
    assert (await claim(client, last, "fixer"))["status"] == "in_progress"
    assert [t["task_id"] for t in await listed(client, status="done")] == ids


async def test_a_stated_blocker_stops_the_lease_and_keeps_the_place(client, clock):
    lead, fixer, rival = await agents(client)
    task = await create(client)
    await claim(client, task, "fixer")
    await fixer.hears(), await rival.hears()
    stuck = await update(client, task, "fixer", "I need an API key", blocked=True)
    assert (stuck["status"], stuck["holder"], stuck["lease_until"]) == (
        "blocked",
        "fixer",
        None,
    )
    assert (stuck["blocker"]["agent"], stuck["blocker"]["text"]) == (
        "fixer",
        "I need an API key",
    )
    assert await lead.hears() == ["task.blocked"]
    await advance(client, clock, 600)
    await create(client)
    assert await fixer.hears() == await rival.hears() == ["task.available"]
    with pytest.raises(ToolError, match="blocked. I need an API key"):
        await claim(client, task, "rival")

    back = await update(client, task, "lead", "It's in the vault", blocked=False)
    assert (back["status"], back["holder"], back["blocker"]) == (
        "in_progress",
        "fixer",
        None,
    )
    assert await fixer.hears() == ["task.available"]
    assert await rival.hears() == []
    # A holder that never comes back loses the task like any other.
    await advance(client, clock, 31)
    await rival.waits_for("task.available")


async def test_a_holder_can_wait_for_a_task_it_found_on_the_way(client):
    lead, fixer, rival = await agents(client)
    task = await create(client)
    await claim(client, task, "fixer")
    found = await create(client)
    await fixer.hears(), await rival.hears()
    waiting = await update(
        client, task, "fixer", "Needs this", blocked_by=[found["task_id"]]
    )
    assert (waiting["status"], waiting["holder"]) == ("blocked", "fixer")
    assert await lead.hears() == []
    await claim(client, found, "rival")
    await finish(client, found, "rival")
    assert (await fixer.hears(), await rival.hears()) == (["task.available"], [])
    (resumed,) = await listed(client, status="in_progress")
    assert (resumed["task_id"], resumed["holder"]) == (task["task_id"], "fixer")


async def test_the_holder_hears_when_someone_else_blocks_its_task(client, clock):
    _, fixer, _ = await agents(client)
    task = await create(client)
    await claim(client, task, "fixer")
    await fixer.hears()
    await update(client, task, "lead", "Hold on", blocked=True)
    assert await fixer.hears() == ["task.blocked"]
    await update(client, task, "lead", "Go on", blocked=False)
    await advance(client, clock, 31)
    await until(lambda: listed(client, status="in_progress"), [])
    # An agent whose lease ended has no place left to keep.
    await update(client, task, "lead", "Hold on", blocked=True)
    await update(client, task, "lead", "Go on", blocked=False)
    assert [t["status"] for t in await listed(client)] == ["ready"]


async def test_a_task_can_be_held_without_a_lease(client, clock):
    _, fixer, rival = await agents(client)
    task = await create(client)
    held = await claim(client, task, "fixer", lease_minutes=0)
    assert (held["status"], held["holder"]) == ("in_progress", "fixer")
    assert (held["lease_minutes"], held["lease_until"]) == (None, None)
    await fixer.hears(), await rival.hears()
    await advance(client, clock, 60 * 24 * 7)
    await create(client)
    assert await fixer.hears() == await rival.hears() == ["task.available"]
    with pytest.raises(ToolError, match="fixer holds this task.$"):
        await claim(client, task, "rival")
    assert (await update(client, task, "fixer", "Halfway"))["lease_until"] is None

    # Its creator can take it back from an agent that never returns.
    with pytest.raises(ToolError, match="fixer holds this task"):
        await finish(client, task, "rival", outcome="released")
    back = await finish(client, task, "lead", "No answer", outcome="released")
    assert (back["status"], back["holder"]) == ("ready", None)
    assert await fixer.hears() == ["task.lease_ending", "task.available"]
    assert await rival.hears() == ["task.available"]
    with pytest.raises(ToolError, match="Nobody holds"):
        await finish(client, task, "lead", outcome="released")
    # The next holder starts from the default lease.
    assert (await claim(client, task, "rival"))["lease_minutes"] == 30


async def test_a_claim_can_change_between_a_lease_and_none(client, clock):
    task = await create(client)
    await claim(client, task, "fixer")
    await claim(client, task, "fixer", lease_minutes=0)
    await advance(client, clock, 60)
    await create(client)
    (held,) = await listed(client, status="in_progress")
    assert held["holder"] == "fixer"
    leased = await claim(client, task, "fixer", lease_minutes=5)
    assert (leased["lease_minutes"], leased["lease_until"] is None) == (5, False)


async def test_labels_sort_tasks_and_events(client):
    filters = {"agent": "fixer", "boards": ["reviews"], "labels": ["docs"]}
    cursor = (await poll_events_mcp(client, "tasks", filters)).cursor
    docs = await create(client, labels=["docs", "urgent", "docs"])
    bug = await create(client, labels=["bug"])
    assert docs["labels"] == ["docs", "urgent"]
    assert await listed(client, label="docs") == [docs]
    batch = await poll_events_mcp(client, "tasks", filters, cursor=cursor)
    assert [event.data["payload"]["task_id"] for event in batch.events] == [
        docs["task_id"]
    ]
    changed = await update(client, bug, "lead", labels=["docs"])
    assert (changed["labels"], changed["update_count"]) == (["docs"], 0)
    assert len(await listed(client, label="docs")) == 2
    for options in ({}, {"blocked": True}):
        with pytest.raises(ToolError, match="Say what happened"):
            await update(client, bug, "lead", **options)
    with pytest.raises(ToolError, match="Claim this task first"):
        await update(client, bug, "rival", labels=[])


async def test_circles_and_unknown_tasks_are_refused(client):
    first = await create(client)
    second = await create(client, blocked_by=[first["task_id"]])
    third = await create(client, blocked_by=[second["task_id"]])
    for blocker in (first, third):
        with pytest.raises(ToolError, match="wait for each other"):
            await update(client, first, "lead", "Oops", blocked_by=[blocker["task_id"]])
    with pytest.raises(ToolError, match="not found"):
        await create(client, blocked_by=["nope"])
    # A refused change leaves nothing behind.
    assert (await listed(client))[0] == first
    # A finished task blocks nothing, so it can't close a circle.
    await finish(client, first, "lead")
    reopened = await create(client, blocked_by=[first["task_id"]])
    assert reopened["status"] == "ready"


@pytest.mark.parametrize("how", ["cancelled", "deleted"])
async def test_losing_a_dependency_asks_the_creator_to_decide(client, how):
    lead, fixer, _ = await agents(client)
    needed = await call(
        client, "create_task", board="other", title="Build", from_="ops"
    )
    task = await create(client, blocked_by=[needed["task_id"]], assignee="fixer")
    if how == "cancelled":
        await finish(client, needed, "ops", "No budget", outcome="cancelled")
    else:
        await call(client, "delete_board", board="other")
    assert (await lead.hears(), await fixer.hears()) == (["task.blocked"], [])
    (stuck,) = await listed(client)
    assert (stuck["status"], stuck["blocked_by"]) == ("blocked", [])
    assert stuck["blocker"]["text"].startswith(f"Build was {how}")
    await update(client, task, "lead", "Go without it", blocked=False)
    assert await fixer.hears() == ["task.available"]


async def test_a_list_shows_the_latest_update_and_one_task_shows_them_all(client):
    task = await create(client)
    await claim(client, task, "fixer")
    for text in ("One", "Two"):
        await update(client, task, "fixer", text)

    async def updates(**options):
        (found,) = await listed(client, **options)
        return [u["text"] for u in found["updates"]], found["update_count"]

    assert await updates() == (["Two"], 2)
    assert await updates(task_id=task["task_id"]) == (["One", "Two"], 2)
    assert await listed(client, task_id="nope") == []


async def test_the_subscription_advertises_its_filters(client):
    offered = {event.name: event for event in await list_events(client)}["tasks"]
    assert set(offered.input_schema["properties"]) == {
        "agent",
        "boards",
        "labels",
        "types",
        "all",
    }
    filters = {"boards": ["reviews"], "agent": "fixer"}
    cursor = (await poll_events_mcp(client, "tasks", filters)).cursor
    task = await create(client)
    await create(client, assignee="rival")
    await call(client, "create_task", board="other", title="No", from_="lead")
    batch = await poll_events_mcp(client, "tasks", filters, cursor=cursor)
    assert [event.data["payload"]["task_id"] for event in batch.events] == [
        task["task_id"]
    ]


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
    assert await ids(status="done") == [third]
    assert await call(client, "delete_board", board="reviews") is True
    assert await ids() == [other["task_id"]]


async def ask(client, **options):
    options = {"channel": "builds", "message": "A test fails.", "from_": "ci"} | options
    return (await call(client, "post", **options))["event_id"]


async def replies(client, message_id):
    thread = await call(client, "read_thread", message_id=message_id)
    return [(m["from"], m["to"], m["message"]) for m in thread["messages"][1:]]


async def test_a_task_from_a_message_replies_when_created_and_finished(client):
    message_id = await ask(client, to=["lead", "watcher"])
    lead = Agent(client, "lead")
    await lead.hears()
    task = await create(client, message_id=message_id)
    assert task["message_id"] == message_id
    created = ("lead", [], "Created a task on reviews: Review")
    assert await replies(client, message_id) == [created]

    await claim(client, task, "fixer")
    await update(client, task, "fixer", "Halfway")
    await finish(client, task, "fixer", "Waits longer now.")
    # The creator is in the thread too, but task.finished already tells it.
    finished = ("fixer", ["ci", "watcher"], "Finished “Review”: Waits longer now.")
    assert await replies(client, message_id) == [created, finished]
    assert await lead.hears() == ["task.finished"]
    thread = await call(client, "read_thread", message_id=message_id)
    assert thread["messages"][-1]["context"] == {
        "task_id": task["task_id"],
        "board": "reviews",
    }


async def test_a_message_can_lead_to_several_tasks(client):
    message_id = await ask(client)
    await create(client, message_id=message_id)
    dropped = await create(client, message_id=message_id)
    released = await claim(client, dropped, "fixer")
    await finish(client, released, "fixer", "Can't", outcome="released")
    await finish(client, dropped, "lead", "Not needed", outcome="cancelled")
    assert [text for *_, text in await replies(client, message_id)] == [
        "Created a task on reviews: Review",
        "Created a task on reviews: Review",
        "Cancelled “Review”: Not needed",
    ]


async def test_a_task_needs_a_message_that_exists(client):
    with pytest.raises(ToolError, match="Message not found"):
        await create(client, message_id="nope")
    assert await listed(client) == []


@pytest.mark.parametrize("how", ["paused", "deleted"])
async def test_a_closed_thread_cannot_stop_a_task_from_finishing(client, how):
    message_id = await ask(client)
    task = await create(client, message_id=message_id)
    if how == "paused":
        await call(client, "update_channel", name="builds", paused=True)
    else:
        await call(client, "delete_channel", name="builds")
    await claim(client, task, "fixer")
    assert (await finish(client, task, "fixer"))["status"] == "done"


async def test_the_app_shows_the_message(client):
    message_id = await ask(client)
    task = await create(client, message_id=message_id)

    async def opened():
        return await client.call_tool("show_tasks", {"task": task["task_id"]})

    shown = await opened()
    quoted = shown.structured_content["message"]
    assert (quoted["channel"], quoted["agent"], quoted["text"]) == (
        "builds",
        "ci",
        "A test fails.",
    )
    assert "From a message by ci in #builds: A test fails." in shown.content[0].text
    await call(client, "delete_message", message_id=message_id, from_="ci")
    assert (await opened()).structured_content["message"] is None


async def test_message_id_needs_the_messages_plugin(tmp_path):
    server = Croncierge(tmp_path / "broker.db", plugins=[Tasks()], scheduler="local")
    async with Client(server) as client:
        with pytest.raises(ToolError, match="messages plugin, which is turned off"):
            await create(client, message_id="any")
        await create(client)


def test_the_task_board_uses_only_the_public_api():
    tree = ast.parse(Path(task_board.__file__).read_text())
    imported = {
        name.name
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.level
        for name in node.names
    }
    assert imported == {
        "Addressed",
        "Event",
        "Messages",
        "Plugin",
        "Sender",
        "Transaction",
    }
    assert imported <= set(croncierge.__all__)
    private = {
        node.attr
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute)
        and node.attr.startswith("_")
        and node.attr != "__init__"
    }
    assert private == set()


def test_the_command_line_can_turn_it_off(tmp_path, monkeypatch, capsys):
    servers = []
    monkeypatch.setattr(Croncierge, "run", lambda self, **_: servers.append(self))
    for flags in ([], ["--disable", "tasks"]):
        path = str(tmp_path / f"{len(flags)}.db")
        monkeypatch.setattr(sys, "argv", ["croncierge", "--db", path, *flags])
        main()
    assert ["tasks" in server._broker.plugins for server in servers] == [True, False]
    monkeypatch.setattr(sys, "argv", ["croncierge", "--disable", "nope"])
    with pytest.raises(SystemExit):
        main()
    assert "invalid choice: 'nope'" in capsys.readouterr().err


async def test_replacing_the_built_in_board_changes_the_default_lease(tmp_path):
    server = Croncierge(
        tmp_path / "broker.db",
        plugins=[Tasks(lease_minutes=60)],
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


async def test_the_board_is_saved_and_its_events_are_not(store):  # noqa: F811
    opened = store()
    server = build_server(store=opened, monitors=False, scheduler="local")
    where = {"plugin": "tasks", "name": "reviews"}
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        task = await create(client)
        found = await call(client, "list_events", **where)
        assert [e["data"]["type"] for e in found["events"]] == ["task.available"]
        shown = await call(client, "show_activity", plugin="tasks")
        assert [e["type"] for e in shown["events"]] == ["task.available"]
        assert opened.recent(now=datetime.now(UTC), limit=10) == []

    server = build_server(store=store(), monitors=False, scheduler="local")
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        [saved] = await listed(client, board="reviews")
        assert saved["task_id"] == task["task_id"]
        assert (await call(client, "list_events", **where))["events"] == []
