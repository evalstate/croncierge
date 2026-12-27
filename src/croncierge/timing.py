"""Calendar rules. Every comparison and every stored deadline uses UTC."""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from cronsim import CronSim, CronSimError
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

_DURATION = re.compile(
    r"(in|every)\s+([1-9][0-9]{0,8})\s*"
    r"(s|secs?|seconds?|m|mins?|minutes?|h|hrs?|hours?|d|days?)",
    re.IGNORECASE,
)
_UNITS = {"s": 1, "m": 60, "h": 3600, "d": 86400}


def zone(name: str) -> ZoneInfo:
    try:
        return ZoneInfo(name)
    except (ValueError, ZoneInfoNotFoundError) as exc:
        raise ValueError(f"Unknown IANA time zone {name!r}") from exc


def _duration(match: re.Match[str]) -> timedelta:
    _, count, unit = match.groups()
    seconds = int(count) * _UNITS[unit[0].lower()]
    if seconds > 366 * 24 * 3600:
        raise ValueError("Durations over 366 days require an absolute time or cron.")
    return timedelta(seconds=seconds)


def instant(
    value: str, timezone: str | None, *, now: datetime | None = None
) -> datetime:
    """Resolve a wall time or a delay relative to this request's clock."""
    if now is not None and (match := _DURATION.fullmatch(value.strip())):
        if match[1].lower() != "in":
            raise ValueError("Use a single time, such as 'in 5m' or an ISO datetime.")
        return now.astimezone(UTC) + _duration(match)
    try:
        dt = datetime.fromisoformat(value.strip())
    except ValueError as exc:
        hint = (
            "Use an ISO datetime or a delay such as 'in 5m'."
            if now is not None
            else "Use an ISO datetime, 'in 5m', 'every 1h', or five-field cron."
        )
        raise ValueError(hint) from exc
    if dt.tzinfo is not None:
        return dt.astimezone(UTC)
    if timezone is None:
        raise ValueError("Include a UTC offset or an IANA timezone for local times.")
    tz = zone(timezone)
    local = dt.replace(tzinfo=tz)
    result = local.astimezone(UTC)
    if result.astimezone(tz).replace(tzinfo=None) != dt:
        raise ValueError(
            f"{value} does not exist in {timezone}. Choose a different time."
        )
    if local.utcoffset() != local.replace(fold=1).utcoffset():
        raise ValueError(f"{value} occurs twice in {timezone}. Specify a UTC offset.")
    return result


def cron_after(expr: str, timezone: str, after: datetime) -> datetime | None:
    try:
        # During the second pass through a repeated hour, CronSim can return
        # fixed wall times from the first pass. Advance the same iterator until
        # the instant is strictly in the future. Hourly jobs keep both folds.
        for local in CronSim(expr, after.astimezone(zone(timezone))):
            candidate = local.astimezone(UTC)
            if candidate > after:
                return candidate
        return None
    except OverflowError:
        return None
    except CronSimError as exc:
        raise ValueError(
            "Invalid or unsatisfiable five-field cron expression."
        ) from exc


class Rule(BaseModel):
    """Resolved once at creation. An interval never drifts after delays or a snooze."""

    model_config = ConfigDict(frozen=True)
    when: str
    timezone: str | None = None
    first: AwareDatetime
    until: AwareDatetime | None = None
    interval_seconds: int | None = Field(default=None, ge=1)
    cron: str | None = None

    @property
    def recurring(self) -> bool:
        return self.interval_seconds is not None or self.cron is not None

    def after(self, moment: datetime) -> datetime | None:
        """First occurrence strictly after moment. Jump directly over elapsed slots."""
        moment = moment.astimezone(UTC)
        if self.until and moment >= self.until:
            return None
        if moment < self.first:
            return self.first
        if self.interval_seconds is not None:
            step = timedelta(seconds=self.interval_seconds)
            try:
                candidate = self.first + ((moment - self.first) // step + 1) * step
            except OverflowError:
                return None
        elif self.cron is not None:
            if not self.timezone:
                raise ValueError("A stored cron rule requires a time zone.")
            candidate = cron_after(self.cron, self.timezone, moment)
        else:
            return None
        # Keep the same upper bound as resolve(), leaving room for UTC offsets.
        if candidate is None or candidate.year >= 9999:
            return None
        return None if self.until and candidate > self.until else candidate


def resolve(
    when: str,
    *,
    now: datetime,
    timezone: str | None = None,
    start: str | None = None,
    until: str | None = None,
) -> Rule:
    """Resolve an alarm or recurrence. Both recurrence bounds are inclusive."""
    if now.tzinfo is None:
        raise ValueError("The clock must be timezone-aware.")
    now = now.astimezone(UTC)
    if timezone is not None:
        zone(timezone)
    when = when.strip()
    if not 1 <= len(when) <= 128:
        raise ValueError("Provide a schedule expression of 1 to 128 characters.")
    anchor = instant(start, timezone, now=now) if start is not None else None
    end = instant(until, timezone, now=now) if until is not None else None
    interval = None
    cron = None
    if match := _DURATION.fullmatch(when):
        step = _duration(match)
        if match[1].lower() == "every":
            interval = int(step.total_seconds())
            first = anchor or (now + step)
            if first <= now:
                first += ((now - first) // step + 1) * step
        else:
            first = now + step
    elif len(when.split()) == 5:
        if not timezone:
            raise ValueError(
                "Cron requires an IANA timezone, for example America/New_York."
            )
        cron = when
        lower = anchor - timedelta(microseconds=1) if anchor and anchor > now else now
        first = cron_after(when, timezone, lower)
        if first is None:
            raise ValueError("No future occurrence of this cron expression.")
    else:
        first = instant(when, timezone)

    if cron is None and interval is None and (anchor or end):
        raise ValueError("Only recurring schedules accept start and until.")
    if first <= now:
        raise ValueError("Schedule the first firing in the future.")
    if first.year >= 9999:
        raise ValueError("Choose an earlier date.")
    if end and first > end:
        raise ValueError("No future occurrence fits before the end time.")
    return Rule(
        when=when,
        timezone=timezone,
        first=first,
        until=end,
        interval_seconds=interval,
        cron=cron,
    )
