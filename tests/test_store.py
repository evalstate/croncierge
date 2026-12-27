import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime, timedelta

import pytest

from croncierge.models import Fired, Schedule
from croncierge.store import SQLiteBook

NOW = datetime(2026, 12, 22, 12, tzinfo=UTC)


@pytest.fixture
def book(tmp_path):
    return SQLiteBook(tmp_path / "cron.db")


def test_preview_and_change(book):
    s = book.create(
        Schedule.create("coffee", "every 5m", now=NOW, topic="home", context={"cup": 1})
    )
    assert [x.minute for x in s.preview()] == [5, 10, 15]
    assert book.list_schedules(topic="office") == []
    assert book.list_schedules(schedule_id=s.id) == [s]
    pause = book.change(s.id, lambda old: old.update(now=NOW, paused=True))
    assert pause.preview() == []
    assert book.list_schedules(include_paused=False) == []
    assert book.take_due(NOW + timedelta(minutes=10), NOW) == ([], None)
    resume = book.change(
        s.id, lambda old: old.update(now=NOW + timedelta(minutes=12), paused=False)
    )
    assert resume.next_at.minute == 15
    snoozed = book.change(s.id, lambda old: old.update(now=NOW, snooze_until="in 18m"))
    assert [x.minute for x in snoozed.preview()] == [18, 20, 25]
    assert book.cancel(s.id)
    assert not book.cancel(s.id)
    with pytest.raises(ValueError, match="not found"):
        book.change(s.id, lambda old: old)


def test_pause_expired_alarm_can_snooze(book):
    s = Schedule.create("coffee", "in 5m", now=NOW).update(paused=True, now=NOW)
    later = NOW + timedelta(hours=1)
    with pytest.raises(ValueError):
        s.update(now=later, paused=False)
    snoozed = book.create(s.update(now=later, snooze_until="in 5m"))
    assert book.take_due(later, NOW) == ([], snoozed.next_at)
    assert book.take_due(snoozed.next_at, NOW) == ([snoozed], None)


def test_reopen_fires_overdue_alarm_and_coalesces_series_once(book):
    series = book.create(Schedule.create("coffee", "every 1m", now=NOW))
    alarm = book.create(Schedule.create("coffee", "in 20m", now=NOW))
    later = NOW + timedelta(hours=8)
    reopened = SQLiteBook(book.path)
    deadline = later + timedelta(minutes=1)
    assert reopened.take_due(later, later) == ([series, alarm], deadline)
    assert SQLiteBook(book.path).take_due(later, later) == ([], deadline)
    assert reopened.list_schedules()[0].id == series.id
    assert len(reopened.list_schedules()) == 1


def test_book_read_and_claim_are_atomic(book):
    s = book.create(Schedule.create("coffee", "in 1m", now=NOW))
    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(lambda _: book.take_due(s.next_at, NOW), range(2)))
    assert [item for batch, _ in results for item in batch] == [s]
    assert book.list_schedules() == []


def test_fire_filters_and_identity():
    s = Schedule.create("coffee", "every 5m", now=NOW, topic="morning")
    event = Fired.from_schedule(s)
    assert event.for_subscription() is event
    assert event.for_subscription(topic="morning") is event
    assert event.for_subscription(schedule_id=s.id) is event
    assert event.for_subscription(schedule_id=s.id, topic="night") is None
    assert event.for_subscription(schedule_id="other") is None
    assert event.event_id == Fired.from_schedule(s).event_id
    successor = s.advance(s.next_at)
    assert successor is not None
    assert event.event_id != Fired.from_schedule(successor).event_id


def test_invalid_snooze_and_payloads():
    s = Schedule.create("coffee", "every 5m", now=NOW, until="2026-12-22T13:00Z")
    for snooze in ("in 2m", "in 2h"):
        with pytest.raises(ValueError):
            s.update(snooze_until=snooze, now=NOW)
    with pytest.raises(ValueError):
        s.update(now=NOW, context={"msg": "!" * 16385})
    with pytest.raises(ValueError):
        s.update(now=NOW, topic="https://example.com/")


def test_a_late_daily_tick_during_a_clock_fold_does_not_refire(book):
    before = datetime(2027, 11, 7, 4, tzinfo=UTC)
    later = datetime(2027, 11, 7, 6, 5, tzinfo=UTC)
    next_day = datetime(2027, 11, 8, 6, 30, tzinfo=UTC)
    s = book.create(
        Schedule.create("daily", "30 1 * * *", timezone="America/New_York", now=before)
    )
    assert book.take_due(later, before) == ([s], next_day)
    assert book.take_due(later, before) == ([], next_day)


def test_timer_lock_is_shared_by_aliases_and_does_not_block_agenda_writes(
    book, tmp_path
):
    alias = tmp_path / "alias.db"
    try:
        alias.symlink_to(book.path)
    except OSError:
        pytest.skip("Creating a symlink requires privileges on this system.")
    second = SQLiteBook(alias)
    with book.own_timer():
        stored = book.create(Schedule.create("review", "in 1h", now=NOW))
        with pytest.raises(RuntimeError, match="already running"), second.own_timer():
            pytest.fail("Two timers acquired the same database")
    with second.own_timer():
        assert second.list_schedules() == [stored]


@pytest.mark.parametrize("damage", ["new_field", "wrong_id", "no_zone", "bad_zone"])
def test_bad_definition_does_not_block_other_callbacks(book, damage, caplog):
    broken = book.create(
        Schedule.create("private note", "0 13 * * *", timezone="UTC", now=NOW)
    )
    good = book.create(Schedule.create("wake", "in 2h", now=NOW))
    later = book.create(Schedule.create("later", "in 3h", now=NOW))
    raw = broken.model_dump(mode="json")
    if damage == "new_field":
        raw["future_field"] = "private note"
    elif damage == "wrong_id":
        raw["id"] = later.id
    elif damage == "no_zone":
        del raw["rule"]["timezone"]
    else:
        raw["rule"]["timezone"] = "Unknown/Zone"
    original = json.dumps(raw)
    with closing(sqlite3.connect(book.path)) as db, db:
        db.execute("UPDATE schedules SET body=? WHERE id=?", (original, broken.id))

    assert book.take_due(good.next_at, NOW) == ([good], later.next_at)
    reopened = SQLiteBook(book.path)
    assert reopened.take_due(good.next_at, good.next_at) == ([], later.next_at)
    assert reopened.list_schedules() == [later]
    assert broken.id in caplog.text and "private note" not in caplog.text
    with closing(sqlite3.connect(book.path)) as db:
        assert db.execute(
            "SELECT body FROM quarantined_schedules WHERE id=?", (broken.id,)
        ).fetchone() == (original,)
    assert reopened.cancel(broken.id)
    assert not reopened.cancel(broken.id)
    assert reopened.take_due(later.next_at, NOW) == ([later], None)


def test_edit_cannot_overwrite_another_schedule_through_an_inconsistent_id(book):
    broken = book.create(Schedule.create("broken", "in 1h", now=NOW))
    valid = book.create(Schedule.create("review", "in 2h", now=NOW))
    with closing(sqlite3.connect(book.path)) as db, db:
        db.execute(
            "UPDATE schedules SET body=? WHERE id=?",
            (broken.model_copy(update={"id": valid.id}).model_dump_json(), broken.id),
        )
    with pytest.raises(ValueError, match=broken.id):
        book.change(broken.id, lambda s: s.update(now=NOW, paused=True))
    assert book.list_schedules(schedule_id=valid.id) == [valid]


def test_failed_quarantine_rolls_back_the_whole_claim(book):
    good = book.create(Schedule.create("wake", "in 1m", now=NOW))
    bad = book.create(Schedule.create("broken", "in 2m", now=NOW))
    with closing(sqlite3.connect(book.path)) as db, db:
        db.execute("UPDATE schedules SET body='invalid' WHERE id=?", (bad.id,))
        db.execute("""
            CREATE TRIGGER stop_move BEFORE INSERT ON quarantined_schedules
            BEGIN SELECT RAISE(ABORT, 'write failed'); END
        """)
    with pytest.raises(sqlite3.IntegrityError, match="write failed"):
        book.take_due(bad.next_at, NOW)
    with closing(sqlite3.connect(book.path)) as db, db:
        assert db.execute("SELECT count(*) FROM schedules").fetchone() == (2,)
        db.execute("DROP TRIGGER stop_move")
    assert book.take_due(bad.next_at, NOW) == ([good], None)
    assert book.take_due(bad.next_at, NOW) == ([], None)
