"""Channels, threads and the subscriptions that follow them, through MCP."""

import os
from datetime import UTC, datetime, timedelta

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import EventsClientExtension, poll_events_mcp
from mcp.shared.exceptions import MCPError
from test_postgres import dsn  # noqa: F401

from croncierge import (
    FEED_EVENT,
    MESSAGE_EVENT,
    Clocks,
    Croncierge,
    Feed,
    PostgresStore,
    SQLiteStore,
    Tasks,
)
from croncierge.amenities import run_timers
from croncierge.definitions import Definition

NOW = datetime(2026, 12, 22, 16, 2, tzinfo=UTC)


@pytest.fixture
async def client(tmp_path):
    server = Croncierge(tmp_path / "broker.db", catalog=False, scheduler="local")
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        yield client


async def call(client, tool, **arguments):
    arguments = {name.rstrip("_"): value for name, value in arguments.items()}
    return (await client.call_tool(tool, arguments)).structured_content


def texts(events):
    return [event["data"]["payload"]["message"] for event in events]


class Listener:
    """Follow one subscription from the moment it opens."""

    def __init__(self, client, filters):
        self.client, self.filters, self.cursor = client, filters, None

    async def read(self):
        batch = await poll_events_mcp(
            self.client, FEED_EVENT, self.filters, cursor=self.cursor
        )
        self.cursor = batch.cursor
        return [event.data["payload"]["message"] for event in batch.events]


async def listeners(client, **filters):
    opened = {name: Listener(client, value) for name, value in filters.items()}
    for listener in opened.values():
        await listener.read()
    return opened


async def heard(opened):
    result = {name: await listener.read() for name, listener in opened.items()}
    return {name: messages for name, messages in result.items() if messages}


async def test_first_post_creates_a_channel_that_keeps_messages_for_a_month(client):
    first = await call(client, "post", channel="builds", message="Red", from_="ci")
    again = await call(client, "post", channel="builds", message="Green", from_="ci")
    assert first["channel_created"] is True
    assert "channel_created" not in again
    channel = await call(client, "get_feed", name="builds")
    assert (channel["type"], channel["retention"]) == ("channel", "30d")


async def test_replies_wake_the_people_in_a_thread(client):
    opened = await listeners(
        client,
        alice={"agent": "alice"},
        bob={"agent": "bob"},
        carol={"agent": "carol"},
        follower={"agent": "dave", "feeds": ["builds"]},
        channel={"feeds": ["builds"]},
    )

    async def reply(to_message, message, from_, **options):
        return await call(
            client,
            "reply",
            message_id=to_message["event_id"],
            message=message,
            from_=from_,
            **options,
        )

    question = await call(
        client, "post", channel="builds", message="Why is CI red?", from_="alice"
    )
    everyone = {"channel": ["Why is CI red?"]}
    assert await heard(opened) == {"follower": ["Why is CI red?"], **everyone}

    answer = await reply(question, "Looking", "bob")
    assert await heard(opened) == {"alice": ["Looking"], "channel": ["Looking"]}

    # Naming an agent brings it in, and wakes only that agent.
    nested = await reply(answer, "Can you review?", "bob", to=["carol"])
    assert nested["data"]["payload"]["thread"] == question["event_id"]
    assert nested["data"]["payload"]["in_reply_to"] == answer["event_id"]
    assert await heard(opened) == {
        "carol": ["Can you review?"],
        "channel": ["Can you review?"],
    }

    thanks = await reply(question, "Thanks", "alice")
    assert thanks["data"]["payload"]["to"] == ["bob", "carol"]
    assert await heard(opened) == {
        "bob": ["Thanks"],
        "carol": ["Thanks"],
        "channel": ["Thanks"],
    }

    quiet = await reply(nested, "Halfway", "bob", to=[])
    assert await heard(opened) == {"channel": ["Halfway"]}

    page = await call(client, "read_thread", message_id=quiet["event_id"], limit=3)
    rest = await call(
        client,
        "read_thread",
        message_id=question["event_id"],
        after=page["next_cursor"],
    )
    assert [post["message"] for post in page["messages"] + rest["messages"]] == [
        "Why is CI red?",
        "Looking",
        "Can you review?",
        "Thanks",
        "Halfway",
    ]
    assert rest["next_cursor"] is None


async def test_thread_subscription_follows_only_that_thread(client):
    ours = await call(client, "post", channel="builds", message="Ours", from_="alice")
    other = await call(client, "post", channel="builds", message="Other", from_="eve")
    await call(client, "create_aggregate", name="digest", sources=["builds"])
    thread = {"threads": [ours["event_id"]]}
    opened = await listeners(
        client,
        thread=thread,
        bob={**thread, "agent": "bob"},
        copies={**thread, "feeds": ["digest"]},
        elsewhere={**thread, "feeds": ["deploys"]},
    )
    for message in (ours, other):
        await call(
            client,
            "reply",
            message_id=message["event_id"],
            message=f"Re {message['data']['payload']['message']}",
            from_="bob",
        )
    await call(
        client,
        "reply",
        message_id=ours["event_id"],
        message="For carol",
        from_="alice",
        to=["carol"],
    )
    # Following a thread by name includes messages for others, but never your own.
    assert await heard(opened) == {
        "thread": ["Re Ours", "For carol"],
        "bob": ["For carol"],
        "copies": ["Re Ours", "For carol"],
    }


def outline(page):
    """Each thread's message, reply count and the replies shown."""
    return [
        (
            thread["message"]["message"],
            thread["reply_count"],
            [post["message"] for post in thread["latest_replies"]],
        )
        for thread in page["threads"]
    ]


async def test_anyone_can_read_a_channel_with_replies_under_each_message(client):
    async def post(message):
        return await call(client, "post", channel="builds", message=message, from_="a")

    async def reply(event, message):
        return await call(
            client, "reply", message_id=event["event_id"], message=message, from_="b"
        )

    first = await post("First")
    await post("Second")
    answer = await reply(first, "One")
    await reply(answer, "Two, to the reply")
    await reply(first, "Three")
    await post("Third")

    page = await call(client, "read_channel", channel="builds", replies=2)
    assert outline(page) == [
        ("Third", 0, []),
        ("First", 3, ["Two, to the reply", "Three"]),
        ("Second", 0, []),
    ]
    assert page["older"] is None

    top = await call(client, "read_channel", channel="builds", limit=2, replies=0)
    assert outline(top) == [("Third", 0, []), ("First", 3, [])]
    rest = await call(client, "read_channel", channel="builds", before=top["older"])
    assert outline(rest) == [("Second", 0, [])]

    quiet = await call(client, "read_channel", channel="builds", since=page["newest"])
    assert (quiet["threads"], quiet["newest"]) == ([], page["newest"])
    await reply(first, "Four")
    changed = await call(
        client, "read_channel", channel="builds", since=page["newest"], replies=1
    )
    assert outline(changed) == [("First", 4, ["Four"])]


async def test_read_channel_covers_only_channels(client):
    await call(client, "create_channel", name="builds")
    await call(client, "create_aggregate", name="digest", sources=["builds"])
    empty = await call(client, "read_channel", channel="builds")
    assert empty["threads"] == []
    with pytest.raises(ToolError, match="list_events"):
        await call(client, "read_channel", channel="digest")
    with pytest.raises(ToolError, match="cursor"):
        await call(client, "read_channel", channel="builds", since="elsewhere:1")


async def test_replies_stay_readable_after_their_message_is_deleted(client):
    first = await call(client, "post", channel="builds", message="First", from_="a")
    thread = first["event_id"]
    await call(client, "reply", message_id=thread, message="One", from_="b")
    await call(client, "delete_event", feed="builds", event_id=thread)
    [left] = (await call(client, "read_channel", channel="builds"))["threads"]
    assert (left["thread"], left["message"], left["reply_count"]) == (thread, None, 1)


def draw(board):
    """Render a message board from nothing but what read_board returned."""
    lines = [
        "  ".join(f"#{c['channel']} ({c['thread_count']})" for c in board["channels"])
    ]
    for thread in board["threads"]:
        opening = thread["message"]
        to = "".join(f" @{name}" for name in opening["to"] or ())
        lines.append(
            f"#{thread['channel']} {opening['from']}:{to} {opening['message']}"
        )
        if hidden := thread["reply_count"] - len(thread["latest_replies"]):
            lines.append(f"  … {hidden} earlier")
        lines += [f"  {r['from']}: {r['message']}" for r in thread["latest_replies"]]
    return lines


async def test_read_board_has_everything_needed_to_draw_and_answer_it(client):
    async def post(channel, message, from_, **options):
        return await call(
            client, "post", channel=channel, message=message, from_=from_, **options
        )

    async def reply(message_id, message, from_):
        await call(client, "reply", message_id=message_id, message=message, from_=from_)

    red = await post("builds", "CI is red", "ci")
    await post("deploys", "Ready to ship?", "deployer", to=["lead"])
    for number in range(1, 5):
        await reply(red["event_id"], f"Attempt {number}", "fixer")

    board = await call(client, "read_board")
    assert draw(board) == [
        "#builds (1)  #deploys (1)",
        "#builds ci: CI is red",
        "  … 1 earlier",
        "  fixer: Attempt 2",
        "  fixer: Attempt 3",
        "  fixer: Attempt 4",
        "#deploys deployer: @lead Ready to ship?",
    ]
    assert [agent["agent"] for agent in board["agents"]] == ["ci", "deployer", "fixer"]
    post_ = board["threads"][1]["message"]
    assert datetime.fromisoformat(post_["posted_at"]).tzinfo

    # The board alone carries the ID needed to answer, and to ask what changed.
    await reply(post_["message_id"], "Ship it", "lead")
    changed = await call(client, "read_board", since=board["newest"])
    assert draw(changed)[1:] == [
        "#deploys deployer: @lead Ready to ship?",
        "  lead: Ship it",
    ]


async def test_board_can_be_narrowed_to_an_agent_or_some_text(client):
    first = await call(client, "post", channel="a", message="Café opens", from_="ann")
    await call(client, "reply", message_id=first["event_id"], message="ok", from_="bo")
    await call(client, "post", channel="b", message="For bo", from_="cy", to=["bo"])
    await call(client, "post", channel="b", message="Unrelated", from_="ann")

    async def found(**filters):
        page = await call(client, "read_board", **filters)
        return [thread["message"]["message"] for thread in page["threads"]]

    assert await found(agent="bo") == ["For bo", "Café opens"]
    assert await found(text="CAFÉ") == ["Café opens"]
    assert await found(agent="cy", text="café") == []
    assert await found(agent="bo", limit=1) == ["For bo"]


async def test_lists_shorten_long_messages_and_read_thread_has_them_whole(client):
    text = "x" * 16384
    sent = await call(
        client, "post", channel="a", message=text, from_="ann", context={"n": 1}
    )
    [thread] = (await call(client, "read_channel", channel="a"))["threads"]
    assert thread["message"]["shortened"] is True
    assert len(thread["message"]["message"]) < len(text)
    assert "context" not in thread["message"]
    whole = await call(client, "read_thread", message_id=sent["event_id"])
    [post] = whole["messages"]
    assert (post["message"], post["context"]) == (text, {"n": 1})


async def test_an_empty_board_can_be_read(client):
    board = await call(client, "read_board")
    assert (board["threads"], board["channels"], board["agents"]) == ([], [], [])


@pytest.mark.parametrize("filters", [{"threads": []}, {"threads": ["x"], "all": True}])
async def test_thread_filter_rejects_empty_or_contradictory_arguments(client, filters):
    with pytest.raises(MCPError):
        await poll_events_mcp(client, FEED_EVENT, filters)


async def test_reply_explains_why_an_event_has_no_thread(client):
    await call(client, "create_channel", name="builds")
    await call(client, "create_aggregate", name="digest", sources=["builds"])
    original = await call(client, "post", channel="builds", message="Hi", from_="ci")
    [copy] = (await call(client, "list_events", feed="digest"))["events"]
    with pytest.raises(ToolError, match=original["event_id"]):
        await call(
            client, "reply", message_id=copy["event_id"], message="Re", from_="bob"
        )
    with pytest.raises(ToolError, match="not found"):
        await call(client, "reply", message_id="missing", message="Re", from_="bob")
    await call(client, "update_feed", name="builds", paused=True)
    with pytest.raises(ToolError, match="paused"):
        await call(
            client, "reply", message_id=original["event_id"], message="Re", from_="bob"
        )


class Now(datetime):
    """A clock that tests can move."""

    current = NOW

    @classmethod
    def now(cls, tz=None):
        return cls.current


@pytest.fixture(params=["sqlite", "postgres"])
def store(request, tmp_path, monkeypatch):
    monkeypatch.setattr(Now, "current", NOW)
    monkeypatch.setattr("croncierge.amenities.datetime", Now)
    if request.param == "sqlite":
        return SQLiteStore(tmp_path / "broker.db")
    if not os.getenv("CRONCIERGE_TEST_POSTGRES"):
        pytest.skip("Set CRONCIERGE_TEST_POSTGRES for PostgreSQL integration tests.")
    return PostgresStore(request.getfixturevalue("dsn"))


def open_board(store):
    server = Croncierge(store=store, catalog=False, scheduler="local")
    board = server._broker.board
    assert board is not None
    return board


def advance(store, board, **elapsed):
    Now.current = NOW + timedelta(**elapsed)
    store.tick(Now.current)
    run_timers(store, {board.name: board})


def rows(store):
    with store._transaction() as db:
        kinds = db.execute("SELECT kind FROM amenity_records ORDER BY kind").fetchall()
    return [kind for (kind,) in kinds]


def test_a_reply_keeps_the_whole_thread(store):
    store.create(Definition.create("builds", retention="1h", now=NOW))
    board = open_board(store)
    question = board.publish("builds", "Question", from_="alice")
    board.publish("builds", "Unrelated")
    advance(store, board, minutes=50)
    answer = board.publish(
        "builds", "Answer", from_="bob", in_reply_to=question.event_id
    )
    advance(store, board, minutes=70)
    thread = board.read_thread(answer.event_id)
    assert [post.message for post in thread.messages] == ["Question", "Answer"]
    [summary] = board.read_board().channels
    assert (summary.thread_count, summary.message_count) == (1, 2)

    advance(store, board, minutes=111)
    with pytest.raises(ValueError, match="expired"):
        board.read_thread(question.event_id)
    assert board.read_board().threads == []
    assert rows(store) == ["Poster", "Poster"]
    advance(store, board, days=31)
    assert rows(store) == []


def test_the_board_can_be_searched_and_paged(store):
    board = open_board(store)
    first = board.publish("a", "Café opens", from_="ann")
    board.publish("b", "For bo", from_="cy", to=["bo"])
    board.publish("b", "Unrelated", from_="ann")
    board.publish(None, "ok", from_="bo", in_reply_to=first.event_id)

    def found(**options):
        page = board.read_board(**options)
        return [t.message.message for t in page.threads if t.message], page

    assert found()[0] == ["Café opens", "Unrelated", "For bo"]
    shown, page = found(agent="bo", limit=1)
    assert shown == ["Café opens"]
    shown, rest = found(agent="bo", limit=1, before=page.older)
    assert (shown, rest.older) == (["For bo"], None)
    assert found(text="CAFÉ")[0] == ["Café opens"]
    assert found(since=page.newest)[0] == []
    assert [c.channel for c in page.channels] == ["a", "b"]
    assert [a.agent for a in page.agents] == ["ann", "bo", "cy"]


def test_deleting_messages_and_channels_clears_the_board(store):
    broker = open_board(store)._broker
    board = broker.board
    first = board.publish("builds", "First", from_="a")
    second = board.publish("builds", "Second", from_="a", in_reply_to=first.event_id)
    kept = board.publish("deploys", "Kept", from_="a")
    page = board.read_thread(first.event_id, limit=1)
    assert broker.delete_event("builds", first.event_id)
    assert not broker.delete_event("builds", first.event_id)
    # The cursor still works after its message is gone.
    rest = board.read_thread(second.event_id, after=page.next_cursor)
    assert [post.message for post in rest.messages] == ["Second"]
    assert broker.delete_event("builds", second.event_id)
    assert [t.thread for t in board.read_board().threads] == [kept.event_id]
    assert broker.delete("deploys")
    assert rows(store) == ["Poster"]


def test_reply_must_name_the_channel_its_message_is_in(store):
    board = open_board(store)
    question = board.publish("builds", "Question")
    with pytest.raises(ValueError, match="'builds'"):
        board.publish("deploys", "Answer", in_reply_to=question.event_id)
    with pytest.raises(ValueError, match="Name a channel"):
        board.publish(None, "Nowhere")


def test_messages_saved_without_the_board_can_be_answered(store):
    """An older server, or one with the board turned off, wrote them."""
    store.create(Definition.create("builds", retention="1h", now=NOW))
    question = store.publish("builds", "Question", from_="alice", now=NOW)
    with store._transaction(write=True) as db:
        db.execute("""UPDATE feeds SET body=replace(body,'"channel"','"topic"')""")
    channel = store.get("builds")
    assert (channel.type, channel.retention) == ("channel", "1h")
    board = open_board(store)
    [post] = board.read_thread(question.event_id).messages
    assert post.message == "Question"
    answer = board.publish(None, "Answer", from_="bob", in_reply_to=question.event_id)
    assert answer.data.payload["to"] == ["alice"]
    thread = board.read_thread(answer.event_id).messages
    assert [post.message_id for post in thread] == [question.event_id, answer.event_id]


async def test_turned_off_channels_still_carry_messages(tmp_path):
    channel = Feed("builds")
    server = Croncierge(
        tmp_path / "broker.db",
        feeds=[channel],
        scheduler="local",
        amenities=[Clocks(), Tasks()],
    )
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        tools = {tool.name for tool in await client.list_tools()}
        assert not tools & {"post", "reply", "read_board"}
        assert "read_board" not in (server.instructions or "")
        opened = await listeners(client, all={"feeds": ["builds"]})
        event = await channel.publish("Green")
        assert await heard(opened) == {"all": ["Green"]}
        with pytest.raises(ValueError, match="messages amenity"):
            await channel.publish("Again", in_reply_to=event.event_id)
        with pytest.raises(RuntimeError, match="turned off"):
            await server.post("builds", "Hi", from_="ci")


async def test_messages_can_be_followed_by_their_own_event_type(client):
    cursors = {}
    filters = {"mine": {"agent": "bob"}, "every": {}}
    for name, options in filters.items():
        batch = await poll_events_mcp(client, MESSAGE_EVENT, options)
        cursors[name] = batch.cursor
    sent = await call(
        client, "post", channel="a", message="For bob", from_="al", to=["bob"]
    )
    await call(client, "post", channel="a", message="For all", from_="bob")

    async def read(name, **options):
        batch = await poll_events_mcp(
            client, MESSAGE_EVENT, filters[name] | options, cursor=cursors[name]
        )
        return [event.data["message"] for event in batch.events]

    assert await read("mine") == ["For bob"]
    assert await read("every") == ["For bob", "For all"]
    assert await read("every", thread=sent["event_id"]) == ["For bob"]


async def test_an_agent_catches_up_on_what_it_has_not_read(client):
    async def unread(**filters):
        page = await call(client, "read_board", unread_by="bob", **filters)
        return {
            thread["message"]["message"]: thread["unread_count"]
            for thread in page["threads"]
        }

    async def mark(*events):
        ids = [event["event_id"] for event in events]
        return (await call(client, "mark_read", message_ids=ids, from_="bob"))["result"]

    async def reply(event, message, from_):
        return await call(
            client, "reply", message_id=event["event_id"], message=message, from_=from_
        )

    red = await call(client, "post", channel="builds", message="Red", from_="ci")
    ship = await call(client, "post", channel="deploys", message="Ship?", from_="al")
    await call(client, "post", channel="deploys", message="Mine", from_="bob")
    first = await reply(red, "Looking", "al")
    last = await reply(red, "Fixed", "al")
    assert await unread() == {"Red": 3, "Ship?": 1}

    assert await mark(first, ship) == 3
    assert await unread() == {"Red": 1}
    # Reading an older message again changes nothing.
    assert await mark(red) == 0
    assert await unread() == {"Red": 1}
    # An answer covers the message it answers, and nothing that came after it.
    await reply(first, "Thanks", "bob")
    assert await unread() == {"Red": 1}
    await reply(last, "Great", "bob")
    assert await unread() == {}
    await reply(ship, "Yes", "al")
    assert await unread(agent="bob") == {}
    assert await unread() == {"Ship?": 1}

    plain = await call(client, "read_board")
    assert all("unread_count" not in thread for thread in plain["threads"])
    with pytest.raises(ToolError, match="not found"):
        await call(client, "mark_read", message_ids=["missing"], from_="bob")


async def test_the_sender_can_edit_a_message(client):
    sent = await call(client, "post", channel="a", message="Teh plan", from_="ann")
    await call(client, "post", channel="a", message="Later", from_="ann")
    opened = await listeners(client, everyone={"all": True})
    edit = {"message_id": sent["event_id"], "message": "The plan"}
    with pytest.raises(ToolError, match="Only ann"):
        await call(client, "edit_message", **edit, from_="bob")
    edited = await call(client, "edit_message", **edit, from_="ann")
    assert (edited["message"], edited["from"]) == ("The plan", "ann")
    assert datetime.fromisoformat(edited["edited_at"]).tzinfo
    # It keeps its place on the board and wakes nobody.
    page = await call(client, "read_channel", channel="a")
    assert [t["message"]["message"] for t in page["threads"]] == ["Later", "The plan"]
    assert "edited_at" not in page["threads"][0]["message"]
    assert await heard(opened) == {}
    await call(client, "delete_event", feed="a", event_id=sent["event_id"])
    with pytest.raises(ToolError, match="not found"):
        await call(client, "edit_message", **edit, from_="ann")


async def test_agents_label_messages_and_find_them_again(client):
    sent = await call(client, "post", channel="a", message="Review?", from_="ann")
    await call(client, "post", channel="a", message="Other", from_="ann")
    opened = await listeners(client, everyone={"all": True})
    target = {"message_id": sent["event_id"]}

    async def label(from_, **changes):
        result = await call(client, "label_message", **target, from_=from_, **changes)
        return result.get("labels")

    async def found(label):
        page = await call(client, "read_board", label=label)
        return [thread["message"]["message"] for thread in page["threads"]]

    await label("bob", add=["👍", "needs-review"])
    await label("bob", add=["👍"])
    assert await label("cat", add=["👍"]) == {
        "👍": ["bob", "cat"],
        "needs-review": ["bob"],
    }
    assert await found("needs-review") == ["Review?"]
    # Anyone can move a message on, and an edit keeps its labels.
    assert await label("cat", add=["approved"], remove=["needs-review"]) == {
        "👍": ["bob", "cat"],
        "approved": ["cat"],
    }
    assert await found("needs-review") == []
    edited = await call(client, "edit_message", **target, message="Done", from_="ann")
    assert "approved" in edited["labels"]
    assert await heard(opened) == {}
    with pytest.raises(ToolError, match="Supply labels"):
        await label("bob")
    with pytest.raises(ToolError, match="up to 20"):
        await label("bob", add=[f"l{number}" for number in range(20)])
