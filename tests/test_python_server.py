"""Exercise the public Python API and its shared MCP state."""

import asyncio
from contextlib import aclosing
from dataclasses import dataclass, field

import pytest
from fastmcp import Client
from fastmcp_events import EventsClientExtension, poll_events_mcp, subscribe_events
from pydantic import BaseModel
from support import build_server

from croncierge import (
    Batch,
    Channel,
    Clock,
    Clocks,
    CodeMonitors,
    Croncierge,
    Messages,
    Monitor,
    MonitorType,
    NamedEvent,
    SQLiteStore,
)


async def test_direct_publishes_and_mcp_tool_calls_share_one_broker(tmp_path):
    server = build_server(store=SQLiteStore(tmp_path / "broker.db"), monitors=False)
    await server.get_plugin(Messages).create_channel("engineering", retention="1h")
    async with Client(server) as client:
        assert (
            await server.get_plugin(Messages).get_channel("engineering")
        ).retention == "1h"
        published = await asyncio.to_thread(
            server.get_plugin(Messages).post, "engineering", "From Python", from_="ci"
        )
        history = await client.call_tool(
            "list_events", {"plugin": "messages", "name": "engineering"}
        )
        assert history.structured_content["events"] == [
            published.model_dump(mode="json")
        ]

        await client.call_tool("create_channel", {"name": "handoff"})
        response = await client.call_tool(
            "post",
            {
                "from": "ci",
                "channel": "handoff",
                "message": "From MCP",
                "context": {"ticket": 12},
            },
        )
        [event] = (await server.list_events("messages", "handoff")).events
        assert event.model_dump(mode="json") == response.structured_content
        board = server.get_plugin(Messages)
        assert await asyncio.to_thread(board.delete_message, event.event_id, from_="ci")
        history = await client.call_tool(
            "list_events", {"plugin": "messages", "name": "handoff"}
        )
        assert history.structured_content["events"] == []


async def test_python_created_clock_fires_as_native_mcp_event(tmp_path):
    server = build_server(store=SQLiteStore(tmp_path / "broker.db"), monitors=False)
    filters = {"clocks": ["rollout-review"], "types": ["clock.fired"]}
    async with (
        Client(server, extensions=[EventsClientExtension()]) as client,
        asyncio.timeout(10),
    ):
        initial = await poll_events_mcp(client, "clocks", filters)
        receipt = await server.get_plugin(Clocks).create_clock(
            "rollout-review",
            when="in 1s",
            note="Review the rollout",
            context={"ticket": 12},
        )
        subscription = subscribe_events(
            client, "clocks", filters, delivery="push", cursor=initial.cursor
        )
        async with aclosing(aiter(subscription)) as stream:
            event = await anext(stream)

        assert event.name == "clocks"
        assert event.data["name"] == receipt.name
        assert event.data["type"] == "clock.fired"
        assert event.data["payload"]["note"] == "Review the rollout"
        assert event.data["payload"]["context"] == {"ticket": 12}
        [record] = (await server.list_events("clocks", receipt.name)).events
        assert record.event_id == event.event_id
        response = await client.call_tool("get_clock", {"name": receipt.name})
        assert response.structured_content["status"] == "completed"


async def test_attached_feed_objects_manage_a_channel_before_serving(tmp_path):
    engineering = Channel("engineering", retention="1h")
    on_call = Channel("on-call")
    server = build_server(tmp_path / "broker.db", items=[engineering, on_call])
    extra = Channel("extra")
    assert server.get_plugin(Messages).add_channel(extra) is extra

    published = await engineering.publish("The rollout has completed")
    event = await on_call.publish("Call back")
    assert (await on_call.list_events()).events == [event]
    assert event.data.name == "on-call"
    assert (await engineering.get()).retention == "1h"

    board = server.get_plugin(Messages)
    for expected in (True, False):
        assert (
            await asyncio.to_thread(board.delete_message, event.event_id, from_="me")
            is expected
        )
    assert (await on_call.list_events()).events == []
    assert (await engineering.list_events()).events == [published]


async def test_configured_feeds_and_events_survive_restart_without_reseeding(tmp_path):
    path = tmp_path / "broker.db"
    engineering = Channel("engineering", retention="1h")
    on_call = Channel("on-call")
    first = build_server(path, items=[engineering, on_call])
    async with Client(first):
        previous = await engineering.publish("Before restart")
        kept = await on_call.publish("Keep this")

    reopened = Croncierge(path)
    async with Client(reopened) as client:
        restored = await reopened.get_plugin(Messages).get_channel("engineering")
        assert (await restored.get()).retention == "1h"
        assert (await restored.list_events()).events == [previous]
        listing = await client.call_tool(
            "list_events", {"plugin": "messages", "name": "on-call"}
        )
        assert listing.structured_content["events"] == [kept.model_dump(mode="json")]

        next_event = await restored.publish("After restart")
        assert (await restored.list_events()).events == [previous, next_event]


async def test_feed_object_management_and_mcp_use_same_state(tmp_path):
    server = Croncierge(tmp_path / "broker.db")
    async with Client(server) as client:
        channel = await server.get_plugin(Messages).create_channel("handoff")
        created = await channel.publish("From Python")
        history = await client.call_tool(
            "list_events", {"plugin": "messages", "name": "handoff"}
        )
        assert history.structured_content["events"] == [created.model_dump(mode="json")]

        await channel.pause()
        assert [
            each.status for each in await server.get_plugin(Messages).list_channels()
        ] == ["paused"]
        await channel.resume()
        assert (await channel.get()).status == "active"

        await client.call_tool("create_channel", {"name": "regular"})
        regular = await server.get_plugin(Messages).get_channel("regular")
        await regular.update(retention="2h")
        detail = await client.call_tool(
            "update_channel", {"name": "regular", "paused": False}
        )
        assert detail.structured_content["retention"] == "2h"
        direct = (await regular.get()).model_dump(mode="json")
        assert detail.structured_content == {
            **direct,
            "now": detail.structured_content["now"],
        }
        assert set(detail.structured_content) == {
            "name",
            "type",
            "status",
            "retention",
            "next_at",
            "config",
            "now",
            "upcoming",
            "completed_at",
            "events",
            "subscription",
            "preview",
        }

        response = await client.call_tool(
            "post", {"from": "ci", "channel": "handoff", "message": "From MCP"}
        )
        _, received = (await channel.list_events()).events
        assert received.model_dump(mode="json") == response.structured_content


async def test_attached_clock_can_be_snoozed_and_read_over_mcp(tmp_path):
    path = tmp_path / "broker.db"
    reminder = Clock("reminder", when="in 1h", note="Review the rollout")
    server = build_server(path, items=[reminder])
    async with Client(server) as client:
        original = await reminder.get()
        await reminder.snooze("in 2h")
        snoozed = await reminder.get()
        assert snoozed.next_at is not None and original.next_at is not None
        assert snoozed.next_at > original.next_at
        assert snoozed.config["note"] == "Review the rollout"
        response = await client.call_tool("get_clock", {"name": "reminder"})
        assert (
            response.structured_content["next_at"]
            == snoozed.model_dump(mode="json")["next_at"]
        )

    reopened = build_server(path, items=[reminder])
    async with Client(reopened) as client:
        response = await client.call_tool("get_clock", {"name": "reminder"})
        expected = snoozed.model_dump(mode="json")["next_at"]
        assert response.structured_content["next_at"] == expected
        restored = await reopened.get_plugin(Clocks).get_clock("reminder")
        assert (await restored.get()).next_at == snoozed.next_at


async def test_unattached_feed_cannot_publish_or_read_history():
    engineering = Channel("engineering")
    with pytest.raises((RuntimeError, ValueError), match="attach|server"):
        await engineering.publish("Unroutable")
    with pytest.raises((RuntimeError, ValueError), match="attach|server"):
        await engineering.list_events()


async def test_feed_cannot_be_rebound_to_another_server(tmp_path):
    engineering = Channel("engineering")
    first = build_server(tmp_path / "first.db", items=[engineering])
    second = Croncierge(tmp_path / "second.db")
    async with Client(first), Client(second):
        with pytest.raises((RuntimeError, ValueError), match="attach|server"):
            second.get_plugin(Messages).add_channel(engineering)
        published = await engineering.publish("First server only")
        assert (await first.list_events("messages", "engineering")).events == [
            published
        ]
        assert await second.get_plugin(Messages).list_channels() == []


class Rollout(BaseModel):
    build: int


@dataclass(frozen=True)
class Rollouts(Monitor):
    ready: asyncio.Event = field(default_factory=asyncio.Event, kw_only=True)

    async def poll(self, cursor: str | None) -> Batch | None:
        if cursor is not None:
            return None
        await self.ready.wait()
        return Batch(
            "build-61", {"61": NamedEvent("rollout.completed", Rollout(build=61))}
        )


async def test_a_python_producer_sends_its_own_events_and_takes_no_messages(tmp_path):
    rollouts = Rollouts("rollouts", events={"rollout.completed": Rollout})
    server = build_server(tmp_path / "broker.db", items=[rollouts], scheduler="local")
    filters = {"monitors": ["rollouts"]}
    async with (
        Client(server, extensions=[EventsClientExtension()]) as client,
        asyncio.timeout(10),
    ):
        initial = await poll_events_mcp(client, "code-monitors", filters)
        with pytest.raises(ValueError, match="Post to a channel"):
            await rollouts.publish("Rejected")
        rollouts.ready.set()
        subscription = subscribe_events(
            client, "code-monitors", filters, delivery="push", cursor=initial.cursor
        )
        async with aclosing(aiter(subscription)) as stream:
            received = await anext(stream)
        assert received.data == {
            "name": "rollouts",
            "type": "rollout.completed",
            "payload": {"build": 61},
        }
        assert set((await rollouts.get()).events) == {"rollout.completed"}
        saved = await rollouts.list_events()
        assert [event.event_id for event in saved.events] == [received.event_id]


@pytest.mark.parametrize("handle_kind", ["attached", "retrieved"])
@pytest.mark.parametrize(
    "operation", ["get", "list_events", "update", "publish", "delete"]
)
async def test_stale_feed_handle_cannot_act_on_same_name_replacement(
    tmp_path, handle_kind, operation
):
    attached = Channel("reviews")
    server = build_server(tmp_path / "broker.db", items=[attached])
    handle = (
        attached
        if handle_kind == "attached"
        else await server.get_plugin(Messages).get_channel("reviews")
    )
    assert await handle.delete()

    replacement = await server.get_plugin(Messages).create_channel("reviews")
    original = await replacement.publish("belongs to the replacement")

    if operation == "delete":
        assert await handle.delete() is False
    else:
        invocations = {
            "get": handle.get,
            "list_events": handle.list_events,
            "update": lambda: handle.update(paused=True),
            "publish": lambda: handle.publish("must not be published"),
        }
        with pytest.raises(ValueError, match="replaced"):
            await invocations[operation]()

    assert (await replacement.get()).status == "active"
    assert (await replacement.list_events()).events == [original]


class RolloutConfig(BaseModel):
    repository: str


class UpdatedRolloutConfig(BaseModel):
    project: str


def build_rollouts(config: RolloutConfig | UpdatedRolloutConfig) -> Monitor:
    return Rollouts("rollouts", events={"rollout.completed": Rollout})


def build_rollouts_for_new_repository(config: RolloutConfig) -> Monitor:
    if config.repository == "org/repo":
        raise ValueError("The old repository is no longer configured.")
    return build_rollouts(config)


@pytest.mark.parametrize(
    "change", ["custom-removed", "schema-changed", "rejects-config", "attached-removed"]
)
async def test_a_reopened_feed_says_when_its_code_no_longer_fits(tmp_path, change):
    path = tmp_path / "broker.db"

    def server(**options):
        return build_server(path, scheduler="local", **options)

    if change == "attached-removed":
        initial = server(
            items=[Rollouts("rollouts", events={"rollout.completed": Rollout})]
        )
    else:
        initial = server(types=[MonitorType("pipeline", RolloutConfig, build_rollouts)])
        await initial.get_plugin(CodeMonitors).create_monitor(
            "rollouts", "pipeline", {"repository": "org/repo"}
        )
    async with Client(initial):
        assert (
            await initial.get_plugin(CodeMonitors).get_monitor("rollouts")
        ).status == "active"

    types = {
        "schema-changed": [
            MonitorType("pipeline", UpdatedRolloutConfig, build_rollouts)
        ],
        "rejects-config": [
            MonitorType("pipeline", RolloutConfig, build_rollouts_for_new_repository)
        ],
    }
    reopened = server(types=types.get(change, []))
    async with Client(reopened) as client:
        [summary] = await reopened.get_plugin(CodeMonitors).list_monitors()
        details = await client.call_tool("get_code_monitor", {"name": "rollouts"})
        assert summary.status == details.structured_content["status"] == "unavailable"
        if change == "rejects-config":
            changed = await client.call_tool(
                "update_code_monitor",
                {"name": "rollouts", "config": {"repository": "org/new-repo"}},
            )
            assert changed.structured_content["status"] == "active"
