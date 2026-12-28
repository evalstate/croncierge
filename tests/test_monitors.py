"""Exercise independent feed reads and cursor recovery with real MCP clients."""

import asyncio
import sqlite3
from contextlib import AsyncExitStack, aclosing, closing
from types import MappingProxyType

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import (
    EventsClientExtension,
    list_events,
    poll_events_mcp,
    subscribe_events,
)
from pydantic import BaseModel
from support import EVENT_NAMES, Message, build_server, next_push

from croncierge import Batch, CodeMonitors, Monitor, NamedEvent, SQLiteStore, monitor

REVIEWS = {"monitors": ["reviews"]}
MESSAGES = {"agent": "me", "channels": ["review-requests"]}


class Upstream:
    """Let a test observe each poll and release its response independently."""

    def __init__(self):
        self.requests: asyncio.Queue[str | None] = asyncio.Queue()
        self.responses: asyncio.Queue[Batch | None] = asyncio.Queue()

    async def poll(self, cursor: str | None) -> Batch | None:
        self.requests.put_nowait(cursor)
        return await self.responses.get()

    def reply(self, batch: Batch | None) -> None:
        self.responses.put_nowait(batch)


def client(server):
    return Client(server, extensions=[EventsClientExtension()])


async def test_feed_read_checks_once_per_call_without_server():
    message = Message(topic="reviews", message="Ready")
    cursors = []

    @monitor("reviews", every=60, model=Message)
    async def reviews(cursor: str | None) -> Batch:
        cursors.append(cursor)
        return Batch(cursor="next", events={"review-1": message})

    batch = await reviews.read(None)
    assert batch is not None
    assert batch.cursor == "next"
    assert batch.events == {"review-1": message}
    assert cursors == [None]

    assert await reviews.read(batch.cursor) is None
    assert cursors == [None, "next"]


async def test_feed_read_rejects_empty_new_cursor():
    @monitor("reviews", every=60, model=Message)
    async def reviews(cursor: str | None) -> Batch:
        return Batch(cursor="")

    with pytest.raises(ValueError, match="nonempty string cursor"):
        await reviews.read("previous")


async def test_one_poller_fans_out_to_two_clients_with_direct_messages(tmp_path):
    upstream = Upstream()

    @monitor("reviews", every=0.05, model=Message)
    async def reviews(cursor: str | None) -> Batch | None:
        return await upstream.poll(cursor)

    server = build_server(tmp_path / "agenda.db", items=[reviews], scheduler="local")
    async with (
        asyncio.timeout(10),
        client(server) as first,
        AsyncExitStack() as stack,
        asyncio.TaskGroup() as tasks,
    ):
        # The feed starts while connected, before either client asks for any events.
        assert await upstream.requests.get() is None
        async with client(server) as second:
            await second.call_tool("create_channel", {"name": "review-requests"})
            direct, first_cursor = await next_push(
                first, "messages", MESSAGES, stack, tasks
            )
            second_cursor = (await poll_events_mcp(second, "messages", MESSAGES)).cursor
            direct_result = await second.call_tool(
                "post",
                {
                    "from": "ci",
                    "channel": "review-requests",
                    "message": "Review requested",
                },
            )
            assert (await direct).event_id == direct_result.structured_content[
                "event_id"
            ]
            feed_event, _ = await next_push(
                first, "code-monitors", REVIEWS, stack, tasks
            )
            assert upstream.requests.empty()

            upstream.reply(
                Batch(
                    cursor="next",
                    events={"item-1": Message(topic="reviews", message="Ready")},
                )
            )
            assert await upstream.requests.get() == "next"
            produced = await feed_event
            assert produced.event_id
            assert "item-1" not in produced.event_id
            assert upstream.requests.empty()
            for host, start in ((first, first_cursor), (second, second_cursor)):
                for plugin, filters, expected in (
                    ("messages", MESSAGES, await direct),
                    ("code-monitors", REVIEWS, produced),
                ):
                    batch = await poll_events_mcp(host, plugin, filters, cursor=start)
                    assert batch.events == [expected]
                assert batch.events[-1].data == {
                    "name": "reviews",
                    "type": "reviews",
                    "payload": {"topic": "reviews", "message": "Ready", "context": {}},
                }


async def test_baseline_cursor_survives_restart_and_none_keeps_it(tmp_path):
    upstream = Upstream()

    @monitor("reviews", every=0.05, model=Message)
    async def reviews(cursor: str | None) -> Batch | None:
        return await upstream.poll(cursor)

    path = tmp_path / "agenda.db"
    async with asyncio.timeout(10):
        async with client(
            build_server(path, items=[reviews], scheduler="local")
        ) as first:
            assert await upstream.requests.get() is None
            initial = (await poll_events_mcp(first, "code-monitors", REVIEWS)).cursor
            upstream.reply(Batch(cursor="initial"))
            assert await upstream.requests.get() == "initial"
            upstream.reply(None)
            assert await upstream.requests.get() == "initial"
            assert not (
                await poll_events_mcp(first, "code-monitors", REVIEWS, cursor=initial)
            ).events

            latest = Batch(
                cursor="processed",
                events={"original": Message(topic="reviews", message="Ready")},
            )
            upstream.reply(latest)
            assert await upstream.requests.get() == "processed"
            upstream.reply(latest)
            assert await upstream.requests.get() == "processed"
            while not (
                found := await poll_events_mcp(
                    first, "code-monitors", REVIEWS, cursor=initial
                )
            ).events:
                await asyncio.sleep(0.01)
            [original] = found.events
            assert original.event_id

        async with client(
            build_server(path, items=[reviews], scheduler="local")
        ) as restarted:
            assert await upstream.requests.get() == "processed"
            resumed = await poll_events_mcp(
                restarted, "code-monitors", REVIEWS, cursor=initial
            )
            # The new process says that it can't tell what the client missed.
            assert resumed.truncated and not resumed.events

            # A monitor that repeats an upstream key sends the same event ID.
            upstream.reply(Batch(cursor="overlap", events=latest.events))
            assert await upstream.requests.get() == "overlap"
            while not (
                again := await poll_events_mcp(
                    restarted, "code-monitors", REVIEWS, cursor=resumed.cursor
                )
            ).events:
                await asyncio.sleep(0.01)
            assert [event.event_id for event in again.events] == [original.event_id]


async def test_failed_batch_rolls_back_without_stalling_clock(tmp_path):
    upstream = Upstream()

    @monitor("reviews", every=0.05, model=Message)
    async def reviews(cursor: str | None) -> Batch | None:
        return await upstream.poll(cursor)

    path = tmp_path / "agenda.db"
    store = SQLiteStore(path)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("""
            CREATE TRIGGER fail_second_review BEFORE INSERT ON outgoing
            WHEN NEW.body LIKE '%Second review%'
            BEGIN
                SELECT RAISE(ABORT, 'temporary event sink failure');
            END
        """)
    server = build_server(store=store, items=[reviews], scheduler="local")
    async with (
        asyncio.timeout(12),
        client(server) as host,
        AsyncExitStack() as stack,
        asyncio.TaskGroup() as tasks,
    ):
        assert await upstream.requests.get() is None
        upstream.reply(Batch(cursor="previous"))
        assert await upstream.requests.get() == "previous"
        initial_cursor = (await poll_events_mcp(host, "code-monitors", REVIEWS)).cursor
        batch = Batch(
            cursor="committed",
            events={
                "first": Message(topic="reviews", message="First review"),
                "second": Message(topic="reviews", message="Second review"),
            },
        )
        upstream.reply(batch)
        assert await upstream.requests.get() == "previous"
        assert store.position(store.get("reviews")) == "previous"
        assert not (await server.list_events("code-monitors", "reviews")).events

        alarm, _ = await next_push(host, "clocks", {"all": True}, stack, tasks)
        await host.call_tool(
            "create_clock",
            {"name": "review-clock", "when": "in 1s"},
        )
        assert (await alarm).data["name"] == "review-clock"

        with closing(sqlite3.connect(path)) as db, db:
            db.execute("DROP TRIGGER fail_second_review")
        upstream.reply(batch)
        assert await upstream.requests.get() == "committed"
        while not (
            delivered := await poll_events_mcp(
                host, "code-monitors", REVIEWS, cursor=initial_cursor
            )
        ).events:
            await asyncio.sleep(0.01)
        assert [event.data["payload"]["message"] for event in delivered.events] == [
            "First review",
            "Second review",
        ]


class Change(BaseModel):
    component: str
    revision: int


async def test_custom_feed_declares_payload_schema_and_delivers_by_type(tmp_path):
    upstream = Upstream()

    @monitor("component.changed", every=0.05, model=Change)
    async def changes(cursor: str | None) -> Batch | None:
        return await upstream.poll(cursor)

    server = build_server(tmp_path / "agenda.db", items=[changes], scheduler="local")
    async with (
        asyncio.timeout(10),
        client(server) as host,
        AsyncExitStack() as stack,
        asyncio.TaskGroup() as tasks,
    ):
        assert await upstream.requests.get() is None
        assert [event.name for event in await list_events(host)] == EVENT_NAMES
        result = (
            await host.call_tool("get_code_monitor", {"name": "component.changed"})
        ).structured_content
        assert result is not None
        schema = result["events"]["component.changed"]
        assert set(schema["required"]) == {"component", "revision"}
        assert schema["properties"]["component"]["type"] == "string"

        incoming, _ = await next_push(
            host, "code-monitors", {"monitors": ["component.changed"]}, stack, tasks
        )
        upstream.reply(
            Batch(
                cursor="next",
                events={
                    "Timer": Change(component="timer", revision=3),
                },
            )
        )
        received = await incoming
        assert received.name == "code-monitors"
        assert received.data == {
            "name": "component.changed",
            "type": "component.changed",
            "payload": {"component": "timer", "revision": 3},
        }


async def test_declared_event_filters_by_type_and_kind(tmp_path):
    class ClassifiedChange(Change):
        kind: str

    upstream = Upstream()

    @monitor(
        "components",
        every=0.05,
        events={"added": ClassifiedChange, "fixed": ClassifiedChange},
    )
    async def changes(cursor: str | None) -> Batch | None:
        return await upstream.poll(cursor)

    async with (
        asyncio.timeout(10),
        client(
            build_server(
                tmp_path / "agenda.db",
                items=[changes],
                scheduler="local",
            )
        ) as host,
    ):
        assert await upstream.requests.get() is None
        arguments = {"monitors": ["components"], "types": ["fixed"], "kinds": ["timer"]}
        cursor = (await poll_events_mcp(host, "code-monitors", arguments)).cursor
        upstream.reply(
            Batch(
                cursor="done",
                events={
                    "added": NamedEvent(
                        "added",
                        ClassifiedChange(
                            component="scheduler", revision=1, kind="timer"
                        ),
                    ),
                    "docs": NamedEvent(
                        "fixed",
                        ClassifiedChange(component="guide", revision=2, kind="docs"),
                    ),
                    "fixed": NamedEvent(
                        "fixed",
                        ClassifiedChange(
                            component="scheduler", revision=3, kind="timer"
                        ),
                    ),
                },
            )
        )
        assert await upstream.requests.get() == "done"
        [selected] = (
            await poll_events_mcp(host, "code-monitors", arguments, cursor=cursor)
        ).events
        assert selected.data == {
            "name": "components",
            "type": "fixed",
            "payload": {"component": "scheduler", "revision": 3, "kind": "timer"},
        }


@pytest.mark.parametrize(
    "invalid",
    [
        {"item": Change(component="timer", revision=1)},
        {"": Message(topic="reviews", message="Ready")},
    ],
)
async def test_malformed_item_does_not_advance_cursor_or_emit(
    tmp_path, invalid: dict[str, BaseModel]
):
    upstream = Upstream()

    @monitor("reviews", every=0.05, model=Message)
    async def reviews(cursor: str | None) -> Batch | None:
        return await upstream.poll(cursor)

    async with (
        asyncio.timeout(10),
        client(
            build_server(tmp_path / "agenda.db", items=[reviews], scheduler="local")
        ) as host,
    ):
        assert await upstream.requests.get() is None
        cursor = (await poll_events_mcp(host, "code-monitors", REVIEWS)).cursor
        upstream.reply(
            Batch(
                cursor="bad",
                events={
                    "otherwise-valid": Message(topic="reviews", message="Ready"),
                    **invalid,
                },
            )
        )
        assert await upstream.requests.get() is None
        assert not (
            await poll_events_mcp(host, "code-monitors", REVIEWS, cursor=cursor)
        ).events


async def no_change(cursor: str | None) -> Batch | None:
    return None


@pytest.mark.parametrize("interval", [0, -1, True, float("inf"), float("nan")])
def test_feed_requires_positive_finite_interval(interval):
    with pytest.raises(ValueError):
        monitor("reviews", every=interval, model=Message)(no_change)


async def test_feed_names_do_not_register_additional_mcp_events(tmp_path):
    sources = [
        monitor(name, every=60, model=Change)(no_change)
        for name in ("schedule.fired", "message.published")
    ]
    async with client(
        build_server(tmp_path / "agenda.db", items=sources, scheduler="local")
    ) as host:
        assert [event.name for event in await list_events(host)] == EVENT_NAMES
        for source in sources:
            response = await host.call_tool("get_code_monitor", {"name": source.name})
            assert response.structured_content is not None
            assert set(response.structured_content["events"]) == {source.name}


async def test_class_feed_instances_expose_shared_event_schemas(tmp_path):
    class Release(BaseModel):
        version: str

    class Issue(BaseModel):
        number: int

    class Repository(Monitor):
        event_models = MappingProxyType(
            {"github.release": Release, "github.issue": Issue}
        )

        async def poll(self, cursor: str | None) -> Batch | None:
            return None

    fast = Repository("fast-repo", every=5)
    slow = Repository("slow-repo", every=60)

    async with client(
        build_server(tmp_path / "agenda.db", items=[fast, slow], scheduler="local")
    ) as host:
        assert (fast.every, slow.every) == (5, 60)
        for source in (fast, slow):
            discovered = (
                await host.call_tool("get_code_monitor", {"name": source.name})
            ).structured_content
            assert discovered is not None
            assert discovered["name"] == source.name
            assert set(discovered["events"]) == {"github.release", "github.issue"}
            assert discovered["events"]["github.release"]["required"] == ["version"]
            assert discovered["events"]["github.issue"]["required"] == ["number"]


def test_server_rejects_duplicate_source_names(tmp_path):
    first = monitor("reviews", every=0.05, model=Message)(no_change)
    duplicate = monitor("reviews", every=1, model=Message)(no_change)
    with pytest.raises(ValueError):
        build_server(
            tmp_path / "agenda.db", items=[first, duplicate], scheduler="local"
        )


async def test_adding_a_producer_while_serving_starts_its_poll_loop(tmp_path):
    upstream = Upstream()

    @monitor("reviews", every=60, model=Change)
    async def reviews(cursor: str | None) -> Batch | None:
        return await upstream.poll(cursor)

    server = build_server(tmp_path / "broker.db", scheduler="local")
    async with client(server) as host, asyncio.timeout(10):
        start = await poll_events_mcp(host, "code-monitors", REVIEWS)
        assert (await host.call_tool("list_code_monitors", {})).data == []
        assert server.get_plugin(CodeMonitors).add_monitor(reviews) is reviews
        assert await upstream.requests.get() is None

        upstream.reply(
            Batch("next", {"release": Change(component="fastmcp", revision=2)})
        )
        subscription = subscribe_events(
            host, "code-monitors", REVIEWS, delivery="push", cursor=start.cursor
        )
        async with aclosing(aiter(subscription)) as stream:
            change = await anext(stream)
        assert change.data == {
            "name": "reviews",
            "type": "reviews",
            "payload": {"component": "fastmcp", "revision": 2},
        }
        history = await reviews.list_events()
        assert [item.event_id for item in history.events] == [change.event_id]


async def test_operator_installed_producer_cannot_be_deleted_over_python_or_mcp(
    tmp_path,
):
    reviews = monitor("reviews", every=60, model=Message)(no_change)
    server = build_server(tmp_path / "broker.db", items=[reviews], scheduler="local")
    async with client(server) as host:
        with pytest.raises(ValueError, match="Pause this monitor"):
            await reviews.delete()
        with pytest.raises(ToolError, match="Pause this monitor"):
            await host.call_tool("delete_code_monitor", {"name": reviews.name})
        assert (await reviews.get()).status == "active"
        await reviews.pause()
        assert (await reviews.get()).status == "paused"


@pytest.mark.parametrize(
    ("declared_name", "payload_model", "error"),
    [("with a space", Change, ValueError), ("component.changed", str, TypeError)],
)
def test_class_feed_rejects_invalid_event_models_at_instantiation(
    declared_name, payload_model, error
):
    class InvalidFeed(Monitor):
        event_models = MappingProxyType({declared_name: payload_model})

        async def poll(self, cursor: str | None) -> Batch | None:
            return None

    with pytest.raises(error):
        InvalidFeed("invalid")
