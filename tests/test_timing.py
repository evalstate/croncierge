from datetime import UTC, datetime, timedelta

import pytest

from croncierge.timing import instant, resolve

NOW = datetime(2026, 12, 22, 16, 2, tzinfo=UTC)
NY = "America/New_York"


def test_relative_alarm_and_interval():
    alarm = resolve("in 20m", now=NOW)
    assert alarm.first == NOW + timedelta(minutes=20)
    assert alarm.after(alarm.first) is None
    every = resolve("every 5m", now=NOW)
    assert every.first.minute == 7
    assert every.after(NOW + timedelta(minutes=16)) == NOW + timedelta(minutes=20)


@pytest.mark.parametrize(
    ("words", "short"),
    [
        ("in 20 minutes", "in 20m"),
        ("in 1 hour", "in 1h"),
        ("every 30 secs", "every 30s"),
        ("Every 2 Days", "every 2d"),
    ],
)
def test_spelled_out_units_match_the_short_form(words, short):
    assert resolve(words, now=NOW).first == resolve(short, now=NOW).first


def test_interval_inclusive_bounds_and_old_anchor():
    rule = resolve(
        "every 5m", start="2026-12-22T16:10Z", until="2026-12-22T16:15Z", now=NOW
    )
    assert rule.first.minute == 10
    assert rule.after(rule.first) == rule.until
    assert rule.until is not None
    assert rule.after(rule.until) is None
    old = resolve("every 5m", start="2000-01-01T00:01Z", now=NOW)
    assert old.first.minute == 6


def test_local_alarm():
    assert resolve("2026-12-23T09:00", now=NOW, timezone=NY).first == datetime(
        2026, 12, 23, 14, tzinfo=UTC
    )
    assert instant("2027-11-07T01:30-05:00", NY).hour == 6


def test_cron_and_dst():
    rule = resolve("0 9 * * 1-5", timezone=NY, now=NOW, start="2027-03-12T09:00")
    assert rule.first == datetime(2027, 3, 12, 14, tzinfo=UTC)
    assert rule.after(rule.first) == datetime(2027, 3, 15, 13, tzinfo=UTC)
    spring = resolve("30 2 * * *", timezone=NY, now=NOW, start="2027-03-14T00:00")
    assert spring.first == datetime(2027, 3, 14, 7, tzinfo=UTC)
    fall = resolve("30 1 * * *", timezone=NY, now=NOW, start="2027-11-07T00:00")
    assert fall.first == datetime(2027, 11, 7, 5, 30, tzinfo=UTC)
    assert fall.after(fall.first) == datetime(2027, 11, 8, 6, 30, tzinfo=UTC)


@pytest.mark.parametrize(
    ("when", "kwargs"),
    [
        ("in 0s", {}),
        ("in 2 months", {}),
        ("every 0m", {}),
        ("every -2h", {}),
        ("every 5m", {"until": "2026-12-22T16:04Z"}),
        ("in 5m", {"start": "2026-12-23T11:00Z"}),
        ("2027-01-01T09:00", {}),
        ("0 5 * * *", {}),
        ("2027-03-14T02:30", {"timezone": NY}),
        ("2027-11-07T01:30", {"timezone": NY}),
        ("0 * * * *", {"timezone": "bogus/zone"}),
        ("* * * * * *", {"timezone": "UTC"}),
        ("0 0 31 2 *", {"timezone": "UTC"}),
        ("2025-01-01T00:00Z", {}),
    ],
)
def test_invalid(when, kwargs):
    with pytest.raises(ValueError):
        resolve(when, now=NOW, **kwargs)


def test_fixed_day_and_daily_cron_have_different_spring_deadlines():
    start = "2027-03-13T09:00"
    elapsed = resolve("every 1d", now=NOW, timezone=NY, start=start)
    wall = resolve("0 9 * * *", now=NOW, timezone=NY, start=start)
    assert elapsed.first == wall.first
    assert elapsed.after(elapsed.first) == datetime(2027, 3, 14, 14, tzinfo=UTC)
    assert wall.after(wall.first) == datetime(2027, 3, 14, 13, tzinfo=UTC)


def test_hourly_cron_includes_both_sides_of_a_fold():
    rule = resolve("0 * * * *", now=NOW, timezone=NY, start="2027-11-07T00:00")
    first_one = datetime(2027, 11, 7, 5, tzinfo=UTC)
    assert rule.after(rule.first) == first_one
    assert rule.after(first_one) == datetime(2027, 11, 7, 6, tzinfo=UTC)


def test_cron_respects_inclusive_local_bounds_in_a_fractional_zone():
    rule = resolve(
        "0 9 * * *",
        now=NOW,
        timezone="Asia/Kathmandu",
        start="2027-01-01T09:00",
        until="2027-01-01T09:00",
    )
    assert rule.first == rule.until == datetime(2027, 1, 1, 3, 15, tzinfo=UTC)
    assert rule.after(rule.first) is None


def test_cron_start_just_after_matching_minute_excludes_that_minute():
    rule = resolve(
        "0 9 * * *", now=NOW, timezone="UTC", start="2027-01-01T09:00:00.000001"
    )
    assert rule.first == datetime(2027, 1, 2, 9, tzinfo=UTC)


def test_leap_day_cron_skips_non_leap_years():
    rule = resolve("0 12 29 2 *", now=NOW, timezone="UTC")
    assert rule.first == datetime(2028, 2, 29, 12, tzinfo=UTC)
    assert rule.after(rule.first) == datetime(2032, 2, 29, 12, tzinfo=UTC)


def test_interval_jumps_from_an_old_anchor_without_accumulating_drift():
    rule = resolve("every 7s", now=NOW, start="2001-02-03T04:05:06.789Z")
    anchor = datetime(2001, 2, 3, 4, 5, 6, 789000, tzinfo=UTC)
    for offset in (0, 1, 60, 86401, 86400000):
        reference = NOW + timedelta(seconds=offset, microseconds=123)
        candidate = rule.after(reference)
        assert candidate is not None
        assert reference < candidate <= reference + timedelta(seconds=7)
        assert (candidate - anchor) % timedelta(seconds=7) == timedelta(0)


def test_clock_requires_an_offset():
    with pytest.raises(ValueError, match="timezone-aware"):
        resolve("in 1m", now=NOW.replace(tzinfo=None))


def test_elapsed_duration_boundary():
    assert resolve("in 366d", now=NOW).first == NOW + timedelta(days=366)
    with pytest.raises(ValueError, match="366 days"):
        resolve("every 367d", now=NOW)


def test_ancient_cron_anchor_uses_the_current_clock():
    rule = resolve("0 9 * * *", now=NOW, timezone="UTC", start="0001-01-01T00:00Z")
    assert rule.first == datetime(2026, 12, 23, 9, tzinfo=UTC)


@pytest.mark.parametrize(
    ("when", "start"),
    [("every 366d", "9998-12-31T12:00Z"), ("0 0 29 2 *", "9996-01-01T00:00Z")],
)
def test_recurrence_stops_at_the_end_of_the_calendar(when, start):
    rule = resolve(when, now=NOW, start=start, timezone="UTC")
    assert rule.after(rule.first) is None


def test_daily_cron_during_the_second_one_am_is_strictly_in_the_future():
    second_hour = datetime(2027, 11, 7, 6, 5, tzinfo=UTC)
    tomorrow = datetime(2027, 11, 8, 6, 30, tzinfo=UTC)
    existing = resolve("30 1 * * *", timezone=NY, now=NOW)
    assert existing.after(second_hour) == tomorrow
    assert resolve("30 1 * * *", timezone=NY, now=second_hour).first == tomorrow


def test_cron_moves_past_every_elapsed_minute_in_a_fold():
    second_hour = datetime(2027, 11, 7, 6, 5, tzinfo=UTC)
    rule = resolve("15,30,45 1 * * *", timezone=NY, now=NOW)
    assert rule.after(second_hour) == datetime(2027, 11, 8, 6, 15, tzinfo=UTC)
    bounded = resolve("30 1 * * *", timezone=NY, now=NOW, until="2027-11-07T07:00Z")
    assert bounded.after(second_hour) is None


def test_relative_bounds_share_one_clock_and_include_the_last_slot():
    rule = resolve("every 5m", now=NOW, until="in 1h")
    assert rule.first == NOW + timedelta(minutes=5)
    assert rule.until is not None
    assert rule.until == NOW + timedelta(hours=1)
    assert rule.after(NOW + timedelta(minutes=55)) == rule.until
    assert rule.after(rule.until) is None
    delayed = resolve("every 5m", now=NOW, start="in 30m", until="in 1h")
    assert delayed.first == NOW + timedelta(minutes=30)
    assert delayed.until == rule.until


def test_relative_bounds_can_limit_wall_clock_cron():
    rule = resolve(
        "*/5 * * * *", now=NOW, timezone="UTC", start="in 8m", until="in 13m"
    )
    assert rule.first == NOW + timedelta(minutes=8)
    assert rule.after(rule.first) == NOW + timedelta(minutes=13)
    assert rule.after(NOW + timedelta(minutes=13)) is None


@pytest.mark.parametrize("bound", ["every 1h", "in 0m", "in 367d"])
def test_invalid_relative_bounds(bound):
    with pytest.raises(ValueError):
        resolve("every 5m", now=NOW, until=bound)
