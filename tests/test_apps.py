"""The boards as apps that a host draws in the conversation."""

import re

import pytest
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from support import build_server

from croncierge import Croncierge, Tasks

APPS = {
    "show_board": "ui://messages/messages.html",
    "show_activity": "ui://activity/activity.html",
    "show_tasks": "ui://tasks/tasks.html",
}


@pytest.fixture
async def client(tmp_path):
    server = build_server(tmp_path / "apps.db", off=["web-monitors"], scheduler="local")
    async with Client(server) as client:
        yield client


async def call(client, name, **arguments):
    if "from_" in arguments:
        arguments["from"] = arguments.pop("from_")
    return await client.call_tool(name, arguments)


async def post(client, channel, message, from_, **more):
    sent = await call(
        client, "post", channel=channel, message=message, from_=from_, **more
    )
    return sent.structured_content["event_id"]


@pytest.mark.parametrize("name", APPS)
async def test_the_page_loads_nothing_else(client, name):
    tools = {tool.name: tool for tool in await client.list_tools()}
    assert tools[name].meta["ui"]["resourceUri"] == APPS[name]
    assert tools[name].annotations.model_dump(by_alias=True)["readOnlyHint"]
    [page] = await client.read_resource(APPS[name])
    assert page.model_dump(by_alias=True)["mimeType"] == "text/html;profile=mcp-app"
    # A closing tag inside the script or the styles would end them early.
    assert page.text.count("</script>") == page.text.count("</style>") == 1
    # Hosts block other origins. This one only names the type of a drawing.
    links = set(re.findall(r"https?://[\w.]+[^\s'\"]*", page.text))
    assert links == {"http://www.w3.org/2000/svg"}
    # Text from agents never becomes markup.
    assert "innerHTML" not in page.text


async def test_apps_leave_with_their_amenity(tmp_path):
    server = Croncierge(tmp_path / "off.db", amenities=[Tasks()])
    async with Client(server) as client:
        assert "show_board" not in {tool.name for tool in await client.list_tools()}
        uris = {str(resource.uri) for resource in await client.list_resources()}
        assert uris == {APPS["show_tasks"]}


async def test_a_mounted_server_still_serves_the_page(tmp_path):
    outer = FastMCP("outer")
    outer.mount(build_server(tmp_path / "in.db", off=["web-monitors"]))
    async with Client(outer) as client:
        tools = {tool.name: tool for tool in await client.list_tools()}
        uri = tools["show_board"].meta["ui"]["resourceUri"]
        [page] = await client.read_resource(uri)
        assert "<title>Message board</title>" in page.text


async def test_show_board_sends_the_page_data_and_the_model_text(client):
    first = await post(client, "builds", "main is red", "ci", to=["fixer"])
    for step in range(5):
        await call(
            client, "reply", message_id=first, message=f"step {step}", from_="fixer"
        )
    await post(client, "docs", "New guide", "writer")

    board = await call(client, "show_board")
    shown = board.structured_content
    assert [thread["channel"] for thread in shown["threads"]] == ["docs", "builds"]
    assert [channel["channel"] for channel in shown["channels"]] == ["builds", "docs"]
    assert [agent["agent"] for agent in shown["agents"]] == ["ci", "fixer", "writer"]
    assert shown["threads"][1]["message"]["from"] == "ci"
    assert len(shown["threads"][1]["latest_replies"]) == 1
    assert shown["open"] is None
    text = board.content[0].text
    assert "ci to fixer: main is red" in text
    assert "(earlier replies: 4)" in text and "step 0" not in text

    for filters in ({"channel": "docs"}, {"text": "GUIDE"}):
        found = (await call(client, "show_board", **filters)).structured_content
        assert [thread["channel"] for thread in found["threads"]] == ["docs"]
        assert len(found["channels"]) == 2

    opened = await call(client, "show_board", thread=first)
    messages = opened.structured_content["open"]["messages"]
    assert [m["message"] for m in messages] == ["main is red"] + [
        f"step {step}" for step in range(5)
    ]
    assert "step 0" in opened.content[0].text

    with pytest.raises(ToolError, match="No channel is named 'nope'"):
        await call(client, "show_board", channel="nope")


async def test_an_agent_sees_what_others_sent_it(client):
    asked = await post(client, "builds", "main is red", "ci", to=["fixer"])
    await post(client, "docs", "Nobody answered this", "fixer")
    await call(client, "reply", message_id=asked, message="On it", from_="fixer")

    async def show(**arguments):
        result = await call(client, "show_board", agent="fixer", **arguments)
        threads = result.structured_content["threads"]
        return result, [(each["thread"], each["unread_count"]) for each in threads]

    assert (await show())[1] == [(asked, 0)]
    assert (await show(unread=True))[1] == []

    for text in ("Thanks", "Still red"):
        await call(client, "reply", message_id=asked, message=text, from_="ci")
    result, threads = await show(unread=True)
    assert threads == [(asked, 2)]
    assert f"thread {asked}, 2 unread" in result.content[0].text
    # Looking at a thread leaves it unread.
    assert (await show(thread=asked))[1] == [(asked, 2)]
    assert (await show())[1] == [(asked, 2)]

    with pytest.raises(ToolError, match="Pass agent"):
        await call(client, "show_board", unread=True)


async def test_show_tasks_groups_work_and_opens_one_task(client):
    async def create(title, **more):
        task = await call(
            client, "create_task", board="tests", title=title, from_="planner", **more
        )
        return task.structured_content["task_id"]

    held, stuck, dropped = [await create(t) for t in ("held", "stuck", "dropped")]
    waiting = await create("waiting", blocked_by=[held])
    await create("ready", assignee="writer")
    for task_id in (held, stuck):
        await call(client, "claim_task", task_id=task_id, from_="fixer")
    for text in ("first note", "second note"):
        await call(client, "update_task", task_id=held, text=text, from_="fixer")
    await call(
        client,
        "update_task",
        task_id=stuck,
        text="Needs a key",
        blocked=True,
        from_="fixer",
    )
    await call(
        client,
        "finish_task",
        task_id=dropped,
        result="no",
        outcome="cancelled",
        from_="planner",
    )

    board = await call(client, "show_tasks")
    shown = board.structured_content
    assert shown["boards"] == ["tests"]
    assert {task["title"]: task["status"] for task in shown["tasks"]} == {
        "held": "in_progress",
        "stuck": "blocked",
        "waiting": "blocked",
        "ready": "ready",
        "dropped": "done",
    }
    [first] = [task for task in shown["tasks"] if task["title"] == "held"]
    assert [update["text"] for update in first["updates"]] == ["second note"]
    text = board.content[0].text
    assert "In progress (1)\n- held" in text
    assert "held by fixer, 29 min left on the lease" in text
    assert ": Needs a key" in text and ": waits for held" in text
    assert "assigned to writer" in text

    opened = await call(client, "show_tasks", task=held)
    updates = opened.structured_content["open"]["updates"]
    assert [update["text"] for update in updates] == ["first note", "second note"]
    assert "first note" in opened.content[0].text
    opened = await call(client, "show_tasks", task=waiting)
    assert "Waits for held (in_progress)" in opened.content[0].text

    async def titles(**filters):
        found = await call(client, "show_tasks", **filters)
        return {task["title"] for task in found.structured_content["tasks"]}

    await call(client, "update_task", task_id=waiting, labels=["docs"], from_="planner")
    assert await titles(label="docs") == {"waiting"}
    assert await titles(agent="fixer") == {"held", "stuck"}
    assert await titles(agent="writer") == {"ready"}

    empty = await call(client, "show_tasks", board="elsewhere")
    assert empty.structured_content["tasks"] == []
    with pytest.raises(ToolError, match="Task not found"):
        await call(client, "show_tasks", task="missing")
