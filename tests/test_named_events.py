"""Exercise event discovery, filtering and delivery through MCP."""

import asyncio
from contextlib import aclosing
from datetime import UTC, datetime

import pytest
from fastmcp import Client, FastMCP
from fastmcp_events import (
    EventsClientExtension,
    list_events,
    poll_events_mcp,
    subscribe_events,
)
from mcp.shared.exceptions import MCPError
from pydantic import BaseModel

from croncierge import NamedEvent, WebMonitors, public_monitor
from croncierge.definitions import Definition
from croncierge.events import AmenityEvents, event_schema, producer_event
from croncierge.monitors import Batch, SourceUpdate, monitor
from croncierge.releases import Release

NOW = datetime(2026, 12, 22, tzinfo=UTC)


@pytest.fixture
async def connection():
    server = FastMCP("Feed event tests")
    events = AmenityEvents()
    model = events.offer(WebMonitors())
    assert model is not None
    server.add_extension(events)

    async def emit(name, type, payload, event_id=None):
        event = model(name=name, type=type, payload=payload)
        await events.emit(event, event_id=event_id)

    async with Client(server, extensions=[EventsClientExtension()]) as client:
        yield client, emit


async def test_event_discovery_exposes_one_open_envelope(connection):
    client, _ = connection
    listing = await list_events(client)
    assert [entry.name for entry in listing] == ["web-monitors"]
    event = listing[0]
    assert set(event.delivery) == {"poll", "push"}
    schema = event.payload_schema
    assert set(schema["required"]) == {"name", "type", "payload"}
    assert schema["properties"]["payload"]["type"] == "object"
    assert "oneOf" not in schema["properties"]["payload"]


@pytest.mark.parametrize(
    "arguments",
    [
        None,
        {},
        {"all": False},
        {"types": ["clock.fired"]},
        {"kinds": ["release"]},
        {"monitors": []},
        {"types": []},
        {"kinds": []},
        {"monitors": "updates"},
        {"monitors": [42]},
        {"types": [""]},
        {"kinds": [None]},
        {"all": True, "agent": "reviewer"},
        {"monitor": "updates"},
    ],
)
async def test_rejects_invalid_subscription_arguments(connection, arguments):
    client, _ = connection
    with pytest.raises(MCPError):
        await poll_events_mcp(client, "web-monitors", arguments)


async def test_poll_explicit_wildcard_receives_multiple_types(connection):
    client, emit = connection
    arguments = {"all": True}
    starting = await poll_events_mcp(client, "web-monitors", arguments)
    assert not starting.events and starting.cursor is not None
    for feed_name, kind in [("clock", "clock.fired"), ("releases", "github.release")]:
        await emit(feed_name, kind, {})

    response = await poll_events_mcp(
        client, "web-monitors", arguments, cursor=starting.cursor
    )
    assert [(event.data["name"], event.data["type"]) for event in response.events] == [
        ("clock", "clock.fired"),
        ("releases", "github.release"),
    ]
    followup = await poll_events_mcp(
        client, "web-monitors", arguments, cursor=response.cursor
    )
    assert not followup.events


async def test_poll_matches_any_value_within_each_filter_and_all_filter_dimensions(
    connection,
):
    client, emit = connection
    arguments = {
        "monitors": ["alpha", "beta"],
        "types": ["example.updated", "github.release"],
        "kinds": ["completed", "release"],
    }
    starting = await poll_events_mcp(client, "web-monitors", arguments)
    for feed_name, event_type, payload, event_id in [
        ("alpha", "example.updated", {"kind": "completed"}, "first"),
        ("Alpha", "github.release", {"kind": "release"}, "wrong-feed"),
        ("alpha", "example.other", {"kind": "completed"}, "wrong-type"),
        ("beta", "github.release", {"kind": "Release"}, "wrong-kind"),
        ("beta", "github.release", {}, "missing-kind"),
        ("beta", "github.release", {"kind": "release"}, "second"),
    ]:
        await emit(feed_name, event_type, payload, event_id)

    response = await poll_events_mcp(
        client, "web-monitors", arguments, cursor=starting.cursor
    )
    assert [event.event_id for event in response.events] == ["first", "second"]


async def test_live_push_can_subscribe_before_a_feed_exists(connection):
    client, emit = connection
    subscription = subscribe_events(
        client, "web-monitors", {"monitors": ["later"]}, delivery="push"
    )
    async with (
        asyncio.timeout(5),
        aclosing(aiter(subscription)) as stream,
        asyncio.TaskGroup() as tasks,
    ):
        incoming = tasks.create_task(anext(stream))
        while subscription.cursor is None:
            assert not incoming.done()
            await asyncio.sleep(0.01)

        await emit("other", "clock.fired", {})
        await emit("later", "clock.fired", {"tick": 1}, "wanted")
        event = await incoming
    assert event.event_id == "wanted"
    assert event.name == "web-monitors"
    assert event.data == {
        "name": "later",
        "type": "clock.fired",
        "payload": {"tick": 1},
    }


@pytest.mark.parametrize(
    ("definition_type", "config", "payload_type"),
    [
        ("channel", {}, "message.published"),
        ("clock", {"when": "in 5m"}, "clock.fired"),
        ("catalog", {"source": "fastmcp"}, "pypi.release"),
        ("catalog", {"source": "github/astral-sh/uv"}, "github.release"),
    ],
)
def test_payload_discovery_uses_definition_event_type(
    definition_type, config, payload_type
):
    definition = Definition.create(
        "updates", type=definition_type, config=config, now=NOW
    )
    source = public_monitor(config["source"]) if definition_type == "catalog" else None
    schemas = event_schema(definition, source)
    assert set(schemas) == {payload_type}
    assert schemas[payload_type]["type"] == "object"
    assert schemas[payload_type]["properties"]


class CustomSettings(BaseModel):
    interval: int


class CustomPayload(BaseModel):
    count: int
    label: str


def build_custom(settings: CustomSettings):
    @monitor(
        "example-producer",
        every=settings.interval,
        events={"example.changed": CustomPayload},
    )
    async def source(cursor):
        return None

    return source


def test_payload_discovery_uses_exact_custom_model_schema():
    definition = Definition.create(
        "custom",
        type="example",
        config={"interval": 10},
        now=NOW,
        models={"example": CustomSettings},
    )
    source = build_custom(CustomSettings(interval=10))
    assert event_schema(definition, source) == {
        "example.changed": CustomPayload.model_json_schema()
    }


async def test_event_discovery_describes_subscription_argument_bounds(connection):
    client, _ = connection
    event = (await list_events(client))[0]
    schema = event.input_schema
    assert schema["additionalProperties"] is False
    fields = schema["properties"]
    assert set(fields) == {"all", "monitors", "types", "kinds"}
    assert (fields["all"]["default"], fields["all"]["type"]) == (False, "boolean")
    for name in ("monitors", "types", "kinds"):
        array = next(part for part in fields[name]["anyOf"] if part["type"] == "array")
        assert array["minItems"] == 1
        assert array["maxItems"] == 100
        assert array["items"]["type"] == "string"
        assert array["items"]["minLength"] == 1
        assert array["items"]["maxLength"] == 96


@pytest.mark.parametrize(
    ("catalog_source", "project", "item"),
    [
        (
            "fastmcp",
            "fastmcp",
            Release(
                version="1.0.0",
                kind="major",
                url="https://pypi.org/project/fastmcp/1.0.0/",
                published_at=NOW,
            ),
        ),
        (
            "pypi/pydantic",
            "pydantic",
            SourceUpdate(
                source="pypi/pydantic",
                kind="major",
                title="pydantic 1.0.0",
                url="https://pypi.org/project/pydantic/1.0.0/",
                occurred_at=NOW,
                details={"project": "pydantic", "version": "1.0.0"},
            ),
        ),
    ],
)
def test_catalog_release_producers_normalize_to_same_typed_payload(
    catalog_source, project, item
):
    definition = Definition.create(
        "releases", type="catalog", config={"source": catalog_source}, now=NOW
    )
    source = public_monitor(catalog_source)
    event = producer_event(definition, source, item)
    assert event.name == "releases"
    assert event.type == "pypi.release"
    assert event.payload == {
        "project": project,
        "version": "1.0.0",
        "kind": "major",
        "url": f"https://pypi.org/project/{project}/1.0.0/",
        "published_at": "2026-12-22T00:00:00Z",
    }


def test_catalog_producer_rejects_payload_from_a_different_model():
    definition = Definition.create(
        "releases", type="catalog", config={"source": "fastmcp"}, now=NOW
    )
    source = public_monitor("fastmcp")
    with pytest.raises(ValueError, match="Invalid event in monitor"):
        producer_event(definition, source, CustomPayload(count=1, label="x"))


class Issue(BaseModel):
    number: int


def build_repository(settings: CustomSettings):
    @monitor(
        "repository-producer",
        every=settings.interval,
        events={"github.release": Release, "github.issue": Issue},
    )
    async def source(cursor):
        return Batch(
            "checkpoint",
            {
                "release": NamedEvent(
                    "github.release",
                    Release(
                        version="1.0.0",
                        kind="major",
                        url="https://example.invalid/releases/1.0.0",
                        published_at=NOW,
                    ),
                ),
                "issue": NamedEvent("github.issue", Issue(number=42)),
            },
        )

    return source


async def test_poll_and_push_filter_named_types_from_the_same_producer(connection):
    definition = Definition.create(
        "repo",
        type="repository",
        config={"interval": 10},
        now=NOW,
        models={"repository": CustomSettings},
    )
    source = build_repository(CustomSettings(interval=10))
    assert event_schema(definition, source) == {
        "github.release": Release.model_json_schema(mode="serialization"),
        "github.issue": Issue.model_json_schema(mode="serialization"),
    }
    batch = await source.read(None)
    assert batch is not None

    client, emit = connection
    releases = {"monitors": ["repo"], "types": ["github.release"]}
    release_start = await poll_events_mcp(client, "web-monitors", releases)
    subscription = subscribe_events(
        client,
        "web-monitors",
        {"monitors": ["repo"], "types": ["github.issue"]},
        delivery="push",
    )
    async with (
        asyncio.timeout(5),
        aclosing(aiter(subscription)) as stream,
        asyncio.TaskGroup() as tasks,
    ):
        incoming = tasks.create_task(anext(stream))
        while subscription.cursor is None:
            assert not incoming.done()
            await asyncio.sleep(0.01)

        for key, item in batch.events.items():
            event = producer_event(definition, source, item)
            await emit(event.name, event.type, event.payload, key)
        issue = await incoming
        release_result = await poll_events_mcp(
            client, "web-monitors", releases, cursor=release_start.cursor
        )

    assert issue.event_id == "issue"
    assert issue.data == {
        "name": "repo",
        "type": "github.issue",
        "payload": {"number": 42},
    }
    assert [event.event_id for event in release_result.events] == ["release"]
    assert release_result.events[0].data["type"] == "github.release"
    assert release_result.events[0].data["payload"]["version"] == "1.0.0"


async def test_same_payload_model_can_be_explicitly_named_twice():
    payload = Issue(number=42)

    @monitor(
        "issues-producer",
        every=5,
        events={"issue.opened": Issue, "issue.closed": Issue},
    )
    async def source(cursor):
        return Batch(
            "checkpoint",
            {
                "open": NamedEvent("issue.opened", payload),
                "close": NamedEvent("issue.closed", payload),
            },
        )

    batch = await source.read(None)
    assert batch is not None
    assert batch.events == {
        "open": NamedEvent("issue.opened", payload),
        "close": NamedEvent("issue.closed", payload),
    }


@pytest.mark.parametrize(
    "invalid",
    [
        NamedEvent("issue.opened", CustomPayload(count=1, label="wrong")),
        NamedEvent("issue.unknown", Issue(number=42)),
        Issue(number=42),
    ],
    ids=["wrong-payload", "undeclared-name", "ambiguous-bare-payload"],
)
async def test_bad_item_prevents_read_returning_any_of_its_batch(invalid):
    @monitor(
        "issues-producer",
        every=5,
        events={"issue.opened": Issue, "issue.closed": Issue},
    )
    async def source(cursor):
        return Batch(
            "checkpoint",
            {
                "valid-first": NamedEvent("issue.opened", Issue(number=41)),
                "bad-second": invalid,
            },
        )

    with pytest.raises(ValueError):
        await source.read(None)
