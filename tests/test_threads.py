"""Channels, threads and the subscriptions that follow them, through MCP."""

from datetime import UTC, datetime, timedelta

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import EventsClientExtension, poll_events_mcp
from mcp.shared.exceptions import MCPError

from croncierge import FEED_EVENT, Croncierge, SQLiteStore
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


@pytest.fixture
def store(tmp_path):
    store = SQLiteStore(tmp_path / "broker.db")
    store.create(Definition.create("builds", retention="1h", now=NOW))
    return store


def test_a_reply_keeps_the_whole_thread(store):
    question = store.publish("builds", "Question", from_="alice", now=NOW)
    store.publish("builds", "Unrelated", from_="eve", now=NOW)
    later = NOW + timedelta(minutes=50)
    store.publish(
        "builds", "Answer", from_="bob", in_reply_to=question.event_id, now=later
    )
    after = NOW + timedelta(minutes=70)
    store.tick(after)
    thread = store.thread(question.event_id, now=after)
    assert [post.message for post in thread.messages] == ["Question", "Answer"]
    assert len(store.history("builds", now=after).events) == 2
    gone = later + timedelta(minutes=61)
    with pytest.raises(ValueError, match="expired"):
        store.thread(question.event_id, now=gone)
    store.tick(gone)
    with store._transaction() as db:
        assert db.execute("SELECT COUNT(*) FROM posts").fetchone() == (0,)


def test_reply_must_name_the_channel_its_message_is_in(store):
    store.create(Definition.create("deploys", now=NOW))
    question = store.publish("builds", "Question", now=NOW)
    with pytest.raises(ValueError, match="'builds'"):
        store.publish("deploys", "Answer", in_reply_to=question.event_id, now=NOW)
    with pytest.raises(ValueError, match="Name a channel"):
        store.publish(None, "Nowhere", now=NOW)


def test_topics_saved_by_an_older_server_become_channels(store):
    question = store.publish("builds", "Question", from_="alice", now=NOW)
    with store._transaction(write=True) as db:
        db.execute("""UPDATE feeds SET body=replace(body,'"channel"','"topic"')""")
        db.execute("UPDATE entries SET body=json_remove(body,'$.data.payload.thread')")
        db.execute("DROP TABLE posts")
    reopened = SQLiteStore(store.path)
    channel = reopened.get("builds")
    assert (channel.type, channel.retention) == ("channel", "1h")
    assert not reopened.ensure(Definition.create("builds", now=NOW))
    answer = reopened.publish(
        None, "Answer", from_="bob", in_reply_to=question.event_id, now=NOW
    )
    assert answer.data.payload["to"] == ["alice"]
    thread = reopened.thread(answer.event_id, now=NOW).messages
    assert [post.message_id for post in thread] == [question.event_id, answer.event_id]
