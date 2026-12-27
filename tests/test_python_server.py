"""Exercise the public Python API and its shared MCP state."""

import asyncio
from contextlib import aclosing
from dataclasses import dataclass, field

import pytest
from fastmcp import Client
from fastmcp_events import EventsClientExtension, poll_events_mcp, subscribe_events
from pydantic import BaseModel

from croncierge import (
    Batch,
    Clock,
    Croncierge,
    Feed,
    FeedType,
    NamedEvent,
    SQLiteStore,
)


async def test_direct_publishes_and_mcp_tool_calls_share_one_broker(tmp_path):
    server = Croncierge(store=SQLiteStore(tmp_path / "broker.db"), catalog=False)
    await server.create_feed("engineering", retention="1h")
    async with Client(server) as client:
        response = await client.call_tool("get_feed", {"name": "engineering"})
        assert response.structured_content["retention"] == "1h"
        published = await server.post("engineering", "From Python", from_="ci")
        history = await client.call_tool("list_events", {"feed": "engineering"})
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
        [event] = (await server.list_events("handoff")).events
        assert event.model_dump(mode="json") == response.structured_content
        assert await server.delete_event("handoff", event.event_id)
        history = await client.call_tool("list_events", {"feed": "handoff"})
        assert history.structured_content["events"] == []


async def test_python_created_clock_fires_as_native_mcp_event(tmp_path):
    server = Croncierge(store=SQLiteStore(tmp_path / "broker.db"), catalog=False)
    filters = {"clocks": ["rollout-review"], "types": ["clock.fired"]}
    async with (
        Client(server, extensions=[EventsClientExtension()]) as client,
        asyncio.timeout(10),
    ):
        initial = await poll_events_mcp(client, "clocks", filters)
        receipt = await server.create_feed(
            "rollout-review",
            type="clock",
            config={
                "when": "in 1s",
                "note": "Review the rollout",
                "context": {"ticket": 12},
            },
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
        [record] = (await server.list_events(receipt.name)).events
        assert record.event_id == event.event_id
        response = await client.call_tool("get_feed", {"name": receipt.name})
        assert response.structured_content["status"] == "completed"


async def test_attached_feed_objects_manage_a_channel_before_serving(tmp_path):
    engineering = Feed("engineering", retention="1h")
    on_call = Feed("on-call")
    server = Croncierge(tmp_path / "broker.db", feeds=[engineering, on_call])
    extra = Feed("extra")
    assert server.add_feed(extra) is extra

    published = await engineering.publish("The rollout has completed")
    event = await on_call.publish("Call back")
    assert (await on_call.list_events()).events == [event]
    assert event.data.name == "on-call"
    assert (await engineering.get()).retention == "1h"

    assert await on_call.delete_event(event.event_id)
    assert not await on_call.delete_event(event.event_id)
    assert (await on_call.list_events()).events == []
    assert (await engineering.list_events()).events == [published]


async def test_configured_feeds_and_events_survive_restart_without_reseeding(tmp_path):
    path = tmp_path / "broker.db"
    engineering = Feed("engineering", retention="1h")
    on_call = Feed("on-call")
    first = Croncierge(path, feeds=[engineering, on_call])
    async with Client(first):
        previous = await engineering.publish("Before restart")
        kept = await on_call.publish("Keep this")

    reopened = Croncierge(path)
    async with Client(reopened) as client:
        restored = await reopened.get_feed("engineering")
        assert (await restored.get()).retention == "1h"
        assert (await restored.list_events()).events == [previous]
        listing = await client.call_tool("list_events", {"feed": "on-call"})
        assert listing.structured_content["events"] == [kept.model_dump(mode="json")]

        next_event = await restored.publish("After restart")
        assert (await restored.list_events()).events == [previous, next_event]


async def test_feed_object_management_and_mcp_use_same_state(tmp_path):
    server = Croncierge(tmp_path / "broker.db")
    async with Client(server) as client:
        channel = await server.create_feed("handoff")
        created = await channel.publish("From Python")
        history = await client.call_tool("list_events", {"feed": "handoff"})
        assert history.structured_content["events"] == [created.model_dump(mode="json")]

        await channel.pause()
        detail = await client.call_tool("get_feed", {"name": "handoff"})
        assert detail.structured_content["status"] == "paused"
        await channel.resume()
        assert (await channel.get()).status == "active"

        await client.call_tool("create_channel", {"name": "regular"})
        regular = await server.get_feed("regular")
        await regular.update(retention="2h")
        detail = await client.call_tool("get_feed", {"name": "regular"})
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
        assert await channel.delete_event(received.event_id)
        assert (await channel.list_events()).events == [created]


async def test_attached_clock_can_be_snoozed_and_read_over_mcp(tmp_path):
    path = tmp_path / "broker.db"
    reminder = Clock("reminder", when="in 1h", note="Review the rollout")
    server = Croncierge(path, feeds=[reminder])
    async with Client(server) as client:
        original = await reminder.get()
        await reminder.snooze("in 2h")
        snoozed = await reminder.get()
        assert snoozed.next_at is not None and original.next_at is not None
        assert snoozed.next_at > original.next_at
        assert snoozed.config["note"] == "Review the rollout"
        response = await client.call_tool("get_feed", {"name": "reminder"})
        assert (
            response.structured_content["next_at"]
            == snoozed.model_dump(mode="json")["next_at"]
        )

    reopened = Croncierge(path, feeds=[reminder])
    async with Client(reopened) as client:
        response = await client.call_tool("get_feed", {"name": "reminder"})
        expected = snoozed.model_dump(mode="json")["next_at"]
        assert response.structured_content["next_at"] == expected
        restored = await reopened.get_feed("reminder")
        assert (await restored.get()).next_at == snoozed.next_at


async def test_unattached_feed_cannot_publish_or_read_history():
    engineering = Feed("engineering")
    with pytest.raises((RuntimeError, ValueError), match="attach|server"):
        await engineering.publish("Unroutable")
    with pytest.raises((RuntimeError, ValueError), match="attach|server"):
        await engineering.list_events()


async def test_feed_cannot_be_rebound_to_another_server(tmp_path):
    engineering = Feed("engineering")
    first = Croncierge(tmp_path / "first.db", feeds=[engineering])
    second = Croncierge(tmp_path / "second.db")
    async with Client(first), Client(second):
        with pytest.raises((RuntimeError, ValueError), match="attach|server"):
            second.add_feed(engineering)
        published = await engineering.publish("First server only")
        assert (await first.list_events("engineering")).events == [published]
        assert await second.list_feeds() == []


class Rollout(BaseModel):
    build: int


@dataclass(frozen=True)
class Rollouts(Feed):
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
    server = Croncierge(tmp_path / "broker.db", feeds=[rollouts], scheduler="local")
    filters = {"monitors": ["rollouts"]}
    async with (
        Client(server, extensions=[EventsClientExtension()]) as client,
        asyncio.timeout(10),
    ):
        initial = await poll_events_mcp(client, "web-monitors", filters)
        with pytest.raises(ValueError, match="Post to a channel"):
            await rollouts.publish("Rejected")
        rollouts.ready.set()
        subscription = subscribe_events(
            client, "web-monitors", filters, delivery="push", cursor=initial.cursor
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
    "operation", ["get", "list_events", "update", "publish", "delete", "delete_event"]
)
async def test_stale_feed_handle_cannot_act_on_same_name_replacement(
    tmp_path, handle_kind, operation
):
    attached = Feed("reviews")
    server = Croncierge(tmp_path / "broker.db", feeds=[attached], catalog=False)
    handle = attached if handle_kind == "attached" else await server.get_feed("reviews")
    assert await handle.delete()

    replacement = await server.create_feed("reviews")
    original = await replacement.publish("belongs to the replacement")

    if operation == "delete":
        assert await handle.delete() is False
    else:
        invocations = {
            "get": handle.get,
            "list_events": handle.list_events,
            "update": lambda: handle.update(paused=True),
            "publish": lambda: handle.publish("must not be published"),
            "delete_event": lambda: handle.delete_event(original.event_id),
        }
        with pytest.raises(ValueError, match="replaced"):
            await invocations[operation]()

    assert (await replacement.get()).status == "active"
    assert (await replacement.list_events()).events == [original]


class RolloutConfig(BaseModel):
    repository: str


class UpdatedRolloutConfig(BaseModel):
    project: str


def build_rollouts(config: RolloutConfig | UpdatedRolloutConfig) -> Feed:
    return Rollouts("rollouts")


def build_rollouts_for_new_repository(config: RolloutConfig) -> Feed:
    if config.repository == "org/repo":
        raise ValueError("The old repository is no longer configured.")
    return build_rollouts(config)


@pytest.mark.parametrize(
    "change", ["custom-removed", "schema-changed", "rejects-config", "attached-removed"]
)
async def test_a_reopened_feed_says_when_its_code_no_longer_fits(tmp_path, change):
    path = tmp_path / "broker.db"

    def server(**options):
        return Croncierge(path, catalog=False, scheduler="local", **options)

    if change == "attached-removed":
        initial = server(feeds=[Rollouts("rollouts")])
    else:
        initial = server(
            feed_types=[FeedType("pipeline", RolloutConfig, build_rollouts)]
        )
        await initial.create_feed("rollouts", "pipeline", {"repository": "org/repo"})
    async with Client(initial):
        assert (await initial.get_feed("rollouts")).status == "active"

    types = {
        "schema-changed": [FeedType("pipeline", UpdatedRolloutConfig, build_rollouts)],
        "rejects-config": [
            FeedType("pipeline", RolloutConfig, build_rollouts_for_new_repository)
        ],
    }
    reopened = server(feed_types=types.get(change, []))
    async with Client(reopened) as client:
        [summary] = await reopened.list_feeds()
        details = await client.call_tool("get_feed", {"name": "rollouts"})
        assert summary.status == details.structured_content["status"] == "unavailable"
        if change == "rejects-config":
            changed = await client.call_tool(
                "update_feed",
                {"name": "rollouts", "config": {"repository": "org/new-repo"}},
            )
            assert changed.structured_content["status"] == "active"
