from datetime import UTC, datetime, timedelta

import pytest
from pydantic import BaseModel, ConfigDict

from croncierge.definitions import FeedRegistry, FeedType
from croncierge.feeds import Feed, feed

NOW = datetime(2026, 12, 22, 16, 2, tzinfo=UTC)


def test_topic_defaults_and_inbox_retention():
    registry = FeedRegistry()
    topic = registry.create("updates", now=NOW)
    assert topic.type == "topic"
    assert topic.name == "updates"
    assert topic.config == {}
    assert topic.publishable
    assert topic.retention == "24h"
    assert topic.clock is None

    inbox = registry.create("inbox", inbox=True, now=NOW)
    assert inbox.inbox
    assert inbox.retention is None


@pytest.mark.parametrize("retention", ["never", "0s", "-1d"])
def test_rejects_invalid_retention(retention):
    with pytest.raises(ValueError):
        FeedRegistry().create("updates", retention=retention, now=NOW)


def test_updates_retention_without_changing_identity():
    registry = FeedRegistry()
    topic = registry.create("updates", now=NOW)
    updated = registry.update(topic, retention="1d", now=NOW)
    assert updated.id == topic.id
    assert updated.retention == "1d"
    assert topic.retention == "24h"


def test_rejects_inbox_with_retention():
    with pytest.raises(ValueError):
        FeedRegistry().create("inbox", inbox=True, retention="1d", now=NOW)


def test_clock_note_update_preserves_relative_deadline_and_completion():
    registry = FeedRegistry()
    alarm = registry.create(
        "alarm", type="clock", config={"when": "in 20m", "note": "before"}, now=NOW
    )
    updated = registry.update(
        alarm, config={"note": "after"}, now=NOW + timedelta(minutes=5)
    )
    assert updated.id == alarm.id
    assert alarm.clock is not None and updated.clock is not None
    assert updated.clock.note == "after"
    assert updated.clock.next_at == alarm.clock.next_at == NOW + timedelta(minutes=20)
    completed = updated.advance(updated.clock.next_at)
    assert completed.clock is None
    assert completed.completed_at == NOW + timedelta(minutes=20)


def test_clock_pause_and_snooze_preserve_recurring_cadence():
    registry = FeedRegistry()
    alarm = registry.create("alarm", type="clock", config={"when": "every 5m"}, now=NOW)
    paused = registry.update(alarm, paused=True, now=NOW)
    assert paused.paused
    resumed = registry.update(paused, paused=False, now=NOW + timedelta(minutes=6))
    assert not resumed.paused
    assert resumed.clock is not None
    assert resumed.clock.next_at == NOW + timedelta(minutes=10)

    snooze = NOW + timedelta(minutes=12)
    snoozed = registry.update(resumed, snooze_until=snooze.isoformat(), now=NOW)
    assert snoozed.clock is not None
    assert snoozed.clock.next_at == snooze
    next_run = snoozed.advance(snooze)
    assert next_run.clock is not None
    assert next_run.clock.next_at == NOW + timedelta(minutes=15)


def test_rejects_pausing_and_snoozing_together():
    registry = FeedRegistry()
    alarm = registry.create("alarm", type="clock", config={"when": "every 5m"}, now=NOW)
    with pytest.raises(ValueError):
        registry.update(
            alarm,
            paused=True,
            snooze_until=(NOW + timedelta(minutes=10)).isoformat(),
            now=NOW,
        )


@pytest.mark.parametrize(
    ("feed_type", "config"),
    [
        ("topic", {"when": "in 5m"}),
        ("clock", {"when": "in 5m", "typo": True}),
        ("clock", {"when": "in 5m", "note": 42}),
        ("aggregate", {"sources": []}),
        ("aggregate", {"sources": ["source", "source"]}),
        ("aggregate", {"sources": ["updates"]}),
        ("missing", {}),
    ],
)
def test_rejects_invalid_feed_definition(feed_type, config):
    with pytest.raises(ValueError):
        FeedRegistry().create("updates", type=feed_type, config=config, now=NOW)


def test_registered_custom_type_builds_producer_from_validated_settings():
    class Settings(BaseModel):
        model_config = ConfigDict(extra="forbid", strict=True)
        interval: int

    def build(settings: Settings):
        @feed("example-producer", every=settings.interval)
        async def producer(cursor):
            return None

        return producer

    registry = FeedRegistry(
        feed_types=(FeedType("example", Settings, build, event_type="example.updated"),)
    )
    definition = registry.create(
        "updates", type="example", config={"interval": 30}, now=NOW
    )
    assert definition.type == "example"
    producer = registry.producer(definition)
    assert isinstance(producer, Feed)
    assert producer.name == "example-producer"
    assert producer.every == 30

    with pytest.raises(ValueError):
        registry.create("updates", type="example", config={"interval": "30"}, now=NOW)


def test_catalog_source_needs_operator_enabled_catalog():
    registry = FeedRegistry()
    definition = registry.create(
        "releases", type="catalog", config={"source": "fastmcp"}, now=NOW
    )
    assert registry.producer(definition) is not None

    disabled = FeedRegistry(catalog=False)
    with pytest.raises(ValueError):
        disabled.create(
            "releases", type="catalog", config={"source": "fastmcp"}, now=NOW
        )
    with pytest.raises(ValueError):
        disabled.producer(definition)


def test_catalog_source_must_be_an_allowed_identifier():
    with pytest.raises(ValueError):
        FeedRegistry().create(
            "external",
            type="catalog",
            config={"source": "not-a-catalog-feed"},
            now=NOW,
        )
