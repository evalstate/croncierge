"""Exercise persisted state transitions at explicit instants."""

from datetime import UTC, datetime, timedelta

import pytest

from croncierge import Fired, Schedule
from croncierge.store import SQLiteBook

NOW = datetime(2027, 1, 31, 23, 55, tzinfo=UTC)


@pytest.fixture
def book(tmp_path):
    return SQLiteBook(tmp_path / "agenda.db")


def test_storage_requires_a_persistent_path():
    with pytest.raises(ValueError, match="file"):
        SQLiteBook(":memory:")


def test_due_batch_reports_remaining_deadlines_and_never_repeats_a_claim(book):
    deadline = NOW + timedelta(minutes=1)
    scheduled = [
        book.create(Schedule.create(f"Check {i}", "in 1m", now=NOW)) for i in range(130)
    ]
    first, wake = book.take_due(deadline, NOW)
    assert len(first) == 128
    assert wake == deadline
    rest, wake = book.take_due(deadline, NOW)
    assert wake is None
    assert [s.id for s in first + rest] == sorted(s.id for s in scheduled)
    assert book.take_due(deadline, NOW) == ([], None)


def test_cancel_after_claim_cannot_revoke_the_claimed_callback(book):
    schedule = book.create(Schedule.create("Report", "every 5m", now=NOW))
    [claimed], _ = book.take_due(schedule.next_at, NOW)
    assert book.cancel(schedule.id)
    assert Fired.from_schedule(claimed).scheduled_for == schedule.next_at
    assert book.take_due(NOW + timedelta(days=1), NOW) == ([], None)


def test_edit_is_reflected_in_claimed_event_after_restart(book):
    schedule = book.create(Schedule.create("Report", "in 5m", now=NOW, topic="drafts"))
    book.change(
        schedule.id,
        lambda old: old.update(
            now=NOW, topic="reports", note="Read", context={"version": 2}
        ),
    )
    reopened = SQLiteBook(book.path)
    [claimed], wake = reopened.take_due(schedule.next_at, schedule.next_at)
    assert wake is None
    event = Fired.from_schedule(claimed)
    assert (event.topic, event.note, event.context) == (
        "reports",
        "Read",
        {"version": 2},
    )
    assert event.schedule_id == schedule.id


def test_late_claim_reports_original_deadline_and_skips_intervening_slots(book):
    schedule = book.create(Schedule.create("Report", "every 5m", now=NOW))
    late = NOW + timedelta(minutes=23)
    [claimed], wake = book.take_due(late, NOW)
    assert claimed.next_at == schedule.next_at
    assert wake == NOW + timedelta(minutes=25)
    assert book.take_due(late, NOW) == ([], wake)


def test_snoozing_to_an_existing_slot_fires_only_once_then_returns_to_cadence(book):
    schedule = book.create(Schedule.create("Report", "every 5m", now=NOW))
    deferred = book.change(
        schedule.id, lambda old: old.update(now=NOW, snooze_until="in 15m")
    )
    assert book.take_due(schedule.next_at, NOW) == ([], deferred.next_at)
    wake = NOW + timedelta(minutes=20)
    assert book.take_due(deferred.next_at, NOW) == ([deferred], wake)
    assert book.take_due(deferred.next_at, NOW) == ([], wake)


def test_snoozing_the_final_occurrence_to_until_retires_the_series(book):
    end = NOW + timedelta(minutes=7)
    schedule = book.create(
        Schedule.create("Report", "every 5m", now=NOW, until=end.isoformat())
    )
    deferred = book.change(
        schedule.id, lambda old: old.update(now=NOW, snooze_until=end.isoformat())
    )
    assert deferred.preview() == [end]
    assert book.take_due(end, NOW) == ([deferred], None)
    assert not book.list_schedules()


def test_failed_resume_of_an_expired_series_leaves_it_paused(book):
    end = NOW + timedelta(minutes=5)
    series = Schedule.create("Report", "every 5m", now=NOW, until=end.isoformat())
    paused = book.create(series.update(now=NOW, paused=True))
    with pytest.raises(ValueError, match="No future"):
        book.change(series.id, lambda old: old.update(now=end, paused=False))
    assert book.list_schedules() == [paused]


def test_boundary_of_utf8_context_is_measured_in_bytes():
    # JSON object syntax accounts for exactly ten bytes in {"id": ""}.
    identifier = "é" * 8187
    schedule = Schedule.create("Report", "in 1m", now=NOW, context={"id": identifier})
    assert schedule.context == {"id": identifier}
    with pytest.raises(ValueError, match="16 KiB"):
        schedule.update(now=NOW, context={"id": identifier + "!"})
