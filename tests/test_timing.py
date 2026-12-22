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
