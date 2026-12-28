"""Saved channels, clocks and monitors, and the types of monitor a server offers."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Annotated, Any, Generic, TypeVar
from uuid import uuid4

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    TypeAdapter,
    field_validator,
    model_validator,
)

from .catalog import (
    STATUS_SERVICES,
    Interval,
    Package,
    Repository,
    Source,
    interval_seconds,
    resolve_source,
)
from .models import Context, Note, Schedule, Topic
from .monitors import MCPMonitor, Monitor
from .npm import NpmPackage
from .timing import instant

Producer = Monitor | MCPMonitor
Settings = TypeVar("Settings", bound=BaseModel)
Retention = Annotated[str, Field(pattern=r"^[1-9][0-9]{0,8}[smhd]$")]
EventCount = Annotated[int, Field(ge=1)]
DEFAULT_RETENTION = "24h"
# Agents return to a conversation long after other events have gone stale.
CHANNEL_RETENTION = "30d"


class ChannelConfig(BaseModel):
    """Open a channel where agents talk to each other. You rarely need this, since post
    creates a channel the first time it is used. Call it to choose how long the channel
    keeps messages."""

    model_config = ConfigDict(extra="forbid")


class ClockConfig(BaseModel):
    """Wake an agent up later, once or on a schedule. Each clock.fired event returns
    the note and context saved here, so include what the agent needs to act on it."""

    model_config = ConfigDict(extra="forbid")

    when: str = Field(
        description="A delay (in 20m), an interval (every 5m), an ISO time or five-field cron.",
        examples=["in 20m", "every 1h", "2028-06-12T09:00", "0 9 * * 1-5"],
    )
    timezone: str | None = Field(
        default=None,
        description="IANA zone, such as America/New_York. Required for cron and for times without a UTC offset.",
    )
    start: str | None = Field(
        default=None,
        description="Earliest firing of a recurring clock, as a delay or an ISO time.",
    )
    stop_at: str | None = Field(
        default=None,
        description="The last time a recurring clock may fire, as a delay such as 'in 1h' or an ISO time.",
    )
    note: Note = Field(
        default="",
        description="What to do when the clock fires. Returned in the event.",
        examples=["Check whether CI passed on fix/repeated-hour."],
    )
    context: Context = Field(
        default_factory=dict,
        description="JSON data to return with the note. Never include credentials.",
    )


def _renamed(config: Any) -> Any:
    """Clocks saved by 0.1.0a1 have until, the earlier name of stop_at."""
    if not isinstance(config, dict) or "until" not in config:
        return config
    renamed = {k: v for k, v in config.items() if k != "until"}
    return renamed | {"stop_at": config["until"]}


class PyPIConfig(BaseModel):
    """Watch stable numeric releases of a public PyPI project."""

    model_config = ConfigDict(extra="forbid")
    package: Package
    every: Interval = "5m"

    @property
    def source(self) -> str:
        return f"pypi/{self.package}"


class NpmConfig(BaseModel):
    """Watch stable releases of a public npm package, including scoped packages."""

    model_config = ConfigDict(extra="forbid")
    package: NpmPackage
    every: Interval = "10m"

    @property
    def source(self) -> str:
        return f"npm/{self.package}"


class GitHubConfig(BaseModel):
    """Watch published releases of a public GitHub repository, excluding prereleases."""

    model_config = ConfigDict(extra="forbid")
    repository: Repository
    every: Interval = "20m"

    @property
    def source(self) -> str:
        return f"github/{self.repository}"


class EarthquakeConfig(BaseModel):
    """Watch USGS earthquakes at or above the minimum magnitude."""

    model_config = ConfigDict(extra="forbid")
    min_magnitude: float = Field(
        default=4.5,
        ge=0,
        le=10,
        multiple_of=0.1,
        allow_inf_nan=False,
        strict=True,
        description="Minimum magnitude, inclusive, to one decimal place.",
        examples=[2.5, 5.0],
    )
    every: Interval = "2m"

    @property
    def source(self) -> str:
        return f"earthquakes/{self.min_magnitude or 0:.1f}"


class IncidentsConfig(BaseModel):
    """Watch incident updates from a supported public status page."""

    model_config = ConfigDict(extra="forbid")
    service: str = Field(
        description="Service whose public status page to check.",
        examples=["github"],
        json_schema_extra={"enum": list(STATUS_SERVICES)},
    )
    every: Interval = "2m"

    @field_validator("service")
    @classmethod
    def known_service(cls, value: str) -> str:
        if value not in STATUS_SERVICES:
            raise ValueError(
                "Choose a service listed in the schema of create_incident_monitor."
            )
        return value

    @property
    def source(self) -> str:
        return f"status/{self.service}"


class CatalogConfig(BaseModel):
    """Watch a catalog source. Omit every for the source's default interval."""

    model_config = ConfigDict(extra="forbid")
    source: str = Field(
        description="Public source ID, such as pypi/<package>, npm/<package> or github/<owner>/<repo>.",
        examples=["status/github", "earthquakes/4.5", "pypi/fastmcp"],
    )
    every: Interval | None = Field(default=None, exclude_if=lambda value: value is None)

    @field_validator("source")
    @classmethod
    def known_source(cls, source: str) -> str:
        return resolve_source(source).id


PUBLIC_TYPES: dict[
    str,
    type[
        CatalogConfig
        | PyPIConfig
        | GitHubConfig
        | NpmConfig
        | EarthquakeConfig
        | IncidentsConfig
    ],
] = {
    "catalog": CatalogConfig,
    "pypi": PyPIConfig,
    "npm": NpmConfig,
    "github": GitHubConfig,
    "earthquake": EarthquakeConfig,
    "incidents": IncidentsConfig,
}


# The code monitors that come with Croncierge, by the name that turns each one on, with
# the type it's saved under.
CODE_MONITORS = {
    "articles": "articles",
    "earthquake": "earthquake",
    "github": "github",
    "incident": "incidents",
    "json": "json",
    "npm": "npm",
    "pypi": "pypi",
    "statuspage": "statuspage",
    "stock": "stock",
    "uptime": "uptime",
    "weather": "rain",
    "x": "x",
}
# The plugin for each saved type. "ai" is a decision monitor from 0.1.0a1.
_PLUGINS = {
    "channel": "messages",
    "clock": "clocks",
    "decision": "decision-monitors",
    "ai": "decision-monitors",
    "agent": "agent-monitors",
}
MONITORS = ("decision-monitors", "agent-monitors", "code-monitors")
# Catalog sources whose first part differs from the type for them.
_FAMILIES = {"status": "incidents", "earthquakes": "earthquake"}
# Saved types that nobody can use as a name.
RESERVED = frozenset({*_PLUGINS, *PUBLIC_TYPES, "rain", "installed", "feed"})


def plugin_of(kind: str) -> str:
    """The built-in plugin for a saved type. Every other monitor is a code monitor."""
    return _PLUGINS.get(kind, "code-monitors")


def _names(fields: str | tuple[str, ...] | None) -> set[str]:
    return {fields} if isinstance(fields, str) else set(fields or ())


@dataclass(frozen=True)
class MonitorType(Generic[Settings]):
    """An operator-supplied, synchronous factory for a configured producer.

    Read credentials from the environment, and name the variables in env. The config is
    visible to every client of this server. Do I/O in poll() or the upstream client, never here.
    """

    name: str
    config_model: type[Settings]
    build: Callable[[Settings], Producer]
    # Opt in only when changing this setting cannot change upstream identity.
    cadence_field: str | tuple[str, ...] | None = None
    # Environment variables it reads, such as an API key. The server names any that is
    # missing when it starts.
    env: str | tuple[str, ...] = ()

    def __post_init__(self) -> None:
        TypeAdapter(Topic).validate_python(self.name)
        if _names(self.cadence_field) - self.config_model.model_fields.keys():
            raise ValueError(
                "cadence_field must name a field in the monitor's settings."
            )


ConfigModels = Mapping[str, type[BaseModel]]
BUILTINS: ConfigModels = {
    "channel": ChannelConfig,
    "clock": ClockConfig,
    **PUBLIC_TYPES,
}


def _settings(models: ConfigModels, kind: str, config: dict[str, Any]) -> BaseModel:
    model = models.get(kind)
    if model is None:
        raise ValueError(f"Unknown type {kind!r}.")
    return model.model_validate(config, extra="forbid")


# Clocks have stop_at in their own settings. Channels only pass on messages.
UNSTOPPABLE = frozenset({"channel", "clock"})


def _schedule(name: str, settings: BaseModel, now: datetime) -> Schedule:
    values = settings.model_dump()
    return Schedule.create(name, now=now, until=values.pop("stop_at"), **values)


def _end(stop_at: str | None, now: datetime) -> datetime | None:
    if stop_at is None:
        return None
    end = instant(stop_at, None, now=now)
    if end <= now:
        raise ValueError("Choose an end time in the future.")
    return end


class Definition(BaseModel):
    """Durable settings and clock state. Producers are rebuilt on startup."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str = Field(default_factory=lambda: uuid4().hex)
    revision: int = Field(default=0, ge=0)
    name: Topic
    type: Topic
    config: dict[str, JsonValue]
    cadence_field: str | tuple[str, ...] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    # None only in databases from when a feed could keep events until deletion.
    retention: Retention | None = DEFAULT_RETENTION
    paused: bool = False
    # Clocks end by their own rule. Omit unset stops so older bodies stay the same.
    stop_n: EventCount | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    stop_at: AwareDatetime | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    clock: Schedule | None = None
    completed_at: AwareDatetime | None = None

    @model_validator(mode="before")
    @classmethod
    def old_names(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        # Any feed could once accept messages or keep its events until deletion.
        data = {k: v for k, v in data.items() if k not in ("inbox", "publishable")}
        if data.get("type") == "clock":
            return data | {"config": _renamed(data.get("config"))}
        if data.get("type") == "topic":
            return data | {"type": "channel"}
        return data

    @model_validator(mode="after")
    def consistent(self) -> Definition:
        if self.lifetime and self.lifetime > timedelta(days=366):
            raise ValueError("Use retention of at most 366 days.")
        if self.type == "clock":
            if (self.clock is None) != (self.completed_at is not None):
                raise ValueError("A clock needs a deadline or a completion time.")
            if self.clock and self.paused != self.clock.paused:
                raise ValueError("Inconsistent clock state.")
        elif self.clock:
            raise ValueError("Only clocks have a deadline.")
        for stop in ("stop_n", "stop_at"):
            if getattr(self, stop) and stop in self.config:
                raise ValueError(f"Set {stop} inside config for this type.")
        if self.type in UNSTOPPABLE and (self.stop_n or self.stop_at):
            raise ValueError(f"A {self.type} does not take stop conditions.")
        return self

    @property
    def kind(self) -> str:
        """The type of monitor, also for one that is saved with only its source."""
        source = self.config.get("source")
        if self.type not in ("catalog", "installed") or not isinstance(source, str):
            return self.type
        try:
            family = resolve_source(source).id.partition("/")[0]
        except ValueError:  # A source that this version no longer has.
            return self.type
        return _FAMILIES.get(family, family)

    @property
    def public_source(self) -> tuple[Source, float] | None:
        """Resolve the target and effective cadence for discovery and storage."""
        if self.type == "installed":
            name = self.config.get("source")
            if not isinstance(name, str):
                return None
            source = resolve_source(name)
            seconds = self.config.get("every_seconds")
            return source, seconds if isinstance(
                seconds, int | float
            ) else source.default_seconds
        model = PUBLIC_TYPES.get(self.type)
        if model is None:
            return None
        settings = model.model_validate(self.config)
        source = resolve_source(settings.source)
        return source, interval_seconds(
            settings.every
        ) if settings.every else source.default_seconds

    @property
    def checkpoint_config(self) -> dict[str, JsonValue]:
        """Checkpoints and event IDs survive interval edits and equivalent aliases."""
        if public := self.public_source:
            return {"source": public[0].id}
        if self.cadence_field is not None:
            ignored = _names(self.cadence_field)
            return {k: v for k, v in self.config.items() if k not in ignored}
        return self.config

    @property
    def lifetime(self) -> timedelta | None:
        if self.retention is None:
            return None
        units = {"s": 1, "m": 60, "h": 3600, "d": 86400}
        return timedelta(seconds=int(self.retention[:-1]) * units[self.retention[-1]])

    def advance(self, now: datetime) -> Definition:
        if self.clock is None or self.paused or self.clock.next_at > now:
            raise ValueError("This clock is not due.")
        following = self.clock.advance(now)
        return self.model_copy(
            update={
                "clock": following,
                "completed_at": None if following else now,
            }
        )

    @classmethod
    def create(
        cls,
        name: str,
        *,
        type: str = "channel",
        config: dict[str, Any] | None = None,
        cadence_field: str | tuple[str, ...] | None = None,
        retention: str | None = None,
        stop_n: int | None = None,
        stop_at: str | None = None,
        now: datetime,
        models: ConfigModels = BUILTINS,
    ) -> Definition:
        settings = _settings(models, type, {} if config is None else config)
        clock = None
        if type == "clock":
            clock = _schedule(name, settings, now)
        return cls(
            name=name,
            type=type,
            config=settings.model_dump(mode="json"),
            cadence_field=cadence_field,
            clock=clock,
            stop_n=stop_n,
            stop_at=_end(stop_at, now),
            retention=retention
            or (CHANNEL_RETENTION if type == "channel" else DEFAULT_RETENTION),
        )

    def update(
        self,
        *,
        config: dict[str, Any] | None = None,
        paused: bool | None = None,
        snooze_until: str | None = None,
        retention: str | None = None,
        stop_n: int | None = None,
        stop_at: str | None = None,
        now: datetime,
        models: ConfigModels = BUILTINS,
    ) -> Definition:
        stops = (stop_n, stop_at)
        if all(v is None for v in (config, paused, snooze_until, retention, *stops)):
            raise ValueError(
                "Supply config, paused, snooze_until, retention, stop_n or stop_at."
            )
        if self.completed_at:
            raise ValueError("This has completed. Create a new one.")
        if self.type == "installed" and (config is not None or any(stops)):
            raise ValueError("This is configured in the server's Python code.")
        if snooze_until is not None and self.clock is None:
            raise ValueError("Only clocks can be snoozed.")

        # Reject work started before a pause/resume or a config change, even
        # when the new settings happen to match the old ones again.
        changes: dict[str, Any] = {"revision": self.revision + 1}
        if retention is not None:
            changes["retention"] = retention
        if stop_n is not None:
            changes["stop_n"] = stop_n
        if stop_at is not None:
            changes["stop_at"] = _end(stop_at, now)
        if paused is not None:
            changes["paused"] = paused
        clock = self.clock
        if config is not None:
            settings = _settings(models, self.type, self.config | config)
            values = settings.model_dump(mode="json")
            changes["config"] = values
            if clock and isinstance(settings, ClockConfig):
                if any(
                    values[k] != self.config.get(k)
                    for k in ("when", "start", "stop_at", "timezone")
                ):
                    clock = _schedule(self.name, settings, now)
                    paused = (
                        self.paused
                        if paused is None and snooze_until is None
                        else paused
                    )
                else:
                    clock = clock.update(
                        now=now, note=settings.note, context=settings.context
                    )
        if clock:
            if paused is not None or snooze_until is not None:
                clock = clock.update(now=now, paused=paused, snooze_until=snooze_until)
            changes.update(clock=clock, paused=clock.paused)
        return Definition.model_validate(self.model_dump() | changes)
