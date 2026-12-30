"""Public sources a monitor can watch. Listing them never contacts an upstream."""

import asyncio
import re
from dataclasses import dataclass, field
from typing import Annotated

from packaging.utils import canonicalize_name
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, TypeAdapter

from . import _snapshots
from ._http import PublicMonitor, snapshot
from ._http import client as _client
from .models import Topic
from .monitors import Batch, MCPMonitor, Monitor, NamedEvent, SourceUpdate
from .npm import NpmRelease, NpmReleases, package_name
from .releases import PackageRelease, Release, poll_releases

_STATUS = {
    "atlassian": "https://status.atlassian.com",
    "claude": "https://status.claude.com",
    "cloudflare": "https://www.cloudflarestatus.com",
    "discord": "https://discordstatus.com",
    "docker": "https://www.dockerstatus.com",
    "figma": "https://status.figma.com",
    "github": "https://www.githubstatus.com",
    "hashicorp": "https://status.hashicorp.com",
    "netlify": "https://www.netlifystatus.com",
    "npm": "https://status.npmjs.org",
    "openai": "https://status.openai.com",
    "python": "https://status.python.org",
    "reddit": "https://www.redditstatus.com",
    "render": "https://status.render.com",
    "supabase": "https://status.supabase.com",
    "vercel": "https://www.vercel-status.com",
}
STATUS_SERVICES = tuple(_STATUS)
# The families that 0.1.0a1 called something else. Saved progress and event IDs keep
# the old name, so that an upgrade loses nothing.
_RENAMED = {"status": "statuspage", "earthquakes": "earthquake"}
_ORIGINAL = {new: old for old, new in _RENAMED.items()}
_QUAKES = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary"


def saved_id(name: str) -> str:
    """The form of a source's ID that the database uses."""
    family, slash, target = name.partition("/")
    return f"{_ORIGINAL.get(family, family)}{slash}{target}"


def _package(value: str) -> str:
    return canonicalize_name(value, validate=True)


def _repository(value: str) -> str:
    owner, _, repo = value.partition("/")
    if "--" in owner or repo in {".", ".."}:
        raise ValueError(
            "Use a public GitHub owner/repository, e.g. PrefectHQ/fastmcp."
        )
    return value.lower()


Package = Annotated[
    str,
    Field(
        max_length=200,
        pattern=r"^[A-Za-z0-9]([A-Za-z0-9._-]*[A-Za-z0-9])?$",
        description="Public PyPI project name, without a version or URL.",
        examples=["fastmcp", "dagster"],
    ),
    AfterValidator(_package),
]
Repository = Annotated[
    str,
    Field(
        pattern=r"^[A-Za-z0-9]([A-Za-z0-9-]{0,37}[A-Za-z0-9])?/[A-Za-z0-9_.-]{1,100}$",
        description="Public GitHub owner/repository, without a URL or credentials.",
        examples=["PrefectHQ/fastmcp"],
    ),
    AfterValidator(_repository),
]


def interval_seconds(value: str) -> int:
    return int(value[:-1]) * {"m": 60, "h": 3600, "d": 86400}[value[-1]]


def _bounded(value: str) -> str:
    if interval_seconds(value) > 365 * 86400:
        raise ValueError("Use an interval from 1m through 365d.")
    return value


Interval = Annotated[
    str,
    Field(
        pattern=r"^[1-9][0-9]{0,5}[mhd]$",
        description="Check every whole number of minutes, hours, or days (1m to 365d).",
        examples=["10m", "1h", "3d"],
    ),
    AfterValidator(_bounded),
]

_PYPI = TypeAdapter(Package)
_GITHUB = TypeAdapter(Repository)
_EVERY = TypeAdapter(Interval)


class SourceInfo(BaseModel):
    """An available source and the subscription for its default name."""

    model_config = ConfigDict(frozen=True)

    id: Topic
    description: str
    every_seconds: float
    event: str
    arguments: dict[str, list[str]]
    kinds: tuple[str, ...]


@dataclass(frozen=True)
class Source:
    """Upstream identity is independent of the local name and cadence."""

    id: str
    description: str
    default_seconds: int
    kinds: tuple[str, ...]

    def producer(
        self, *, name: str | None = None, seconds: float | None = None
    ) -> Monitor:
        every = self.default_seconds if seconds is None else seconds
        if self.id.startswith("npm/"):
            return NpmReleases(
                name or self.id, every=every, model=NpmRelease, package=self.id[4:]
            )
        return _CatalogMonitor(
            name or self.id, every=every, model=SourceUpdate, target=self.id
        )


def resolve_source(name: str) -> Source:
    """Resolve fixed sources and validate dynamic IDs without contacting the origin."""
    # 0.1.0a1 saved this source without its family.
    name = "pypi/fastmcp" if name == "fastmcp" else name
    family, _, target = name.partition("/")
    family = _RENAMED.get(family, family)
    if family == "pypi":
        project = _PYPI.validate_python(target)
        return Source(
            f"pypi/{project}",
            f"Stable {project} releases on PyPI",
            300,
            ("major", "minor", "patch"),
        )
    if family == "npm":
        package = package_name.validate_python(target)
        return Source(
            f"npm/{package}",
            f"Stable {package} releases on npm",
            600,
            ("major", "minor", "patch"),
        )
    if family == "github":
        repo = _GITHUB.validate_python(target)
        return Source(
            f"github/{repo}", f"Published {repo} releases", 1200, ("release",)
        )
    if family == "statuspage" and target in _STATUS:
        return Source(
            f"statuspage/{target}",
            f"Incident updates from {_STATUS[target]}",
            120,
            ("investigating", "identified", "monitoring", "resolved", "postmortem"),
        )
    if family == "earthquake":
        if not re.fullmatch(r"(?:[0-9](?:\.[0-9])?|10(?:\.0)?)", target):
            raise ValueError(
                "Use earthquake/<magnitude> from 0 to 10 with at most one decimal place."
            )
        minimum = f"{float(target):.1f}"
        return Source(
            f"earthquake/{minimum}",
            f"USGS earthquakes of magnitude {minimum} or greater",
            120,
            ("earthquake",),
        )
    raise ValueError(
        "Unknown source. Use pypi/<package>, npm/<package>, github/<owner>/<repo>, or an ID from 'croncierge sources'."
    )


def public_sources() -> tuple[SourceInfo, ...]:
    """List fixed sources and examples. Any valid public project can be configured."""
    names = (
        "pypi/fastmcp",
        "github/astral-sh/uv",
        "npm/typescript",
        *(f"statuspage/{service}" for service in _STATUS),
        "earthquake/4.5",
    )
    return tuple(
        SourceInfo(
            id=source.id,
            description=source.description,
            every_seconds=source.default_seconds,
            event="code-monitors",
            arguments={"monitors": [source.id]},
            kinds=source.kinds,
        )
        for source in map(resolve_source, names)
    )


def public_monitor(name: str, *, every: str | None = None) -> Monitor:
    """Build a public source for Python or --monitor. No I/O until the first read."""
    source = resolve_source(name)
    if source.id.startswith("npm/@"):
        raise ValueError(
            "Use create_npm_monitor with a local name for a scoped npm package."
        )
    if len(source.id) > 96:
        raise ValueError(
            "Use the corresponding MCP creation tool with a shorter local name for source IDs over 96 characters."
        )
    seconds = (
        interval_seconds(_EVERY.validate_python(every)) if every is not None else None
    )
    # Agents may already subscribe to a monitor by its old name.
    old = saved_id(source.id)
    return source.producer(
        name=old if name.partition("/")[0] in _RENAMED else None, seconds=seconds
    )


@dataclass(frozen=True)
class _CatalogMonitor(PublicMonitor):
    target: str = field(kw_only=True)

    @property
    def source_id(self) -> str:
        return self.target

    @property
    def event_models(self):
        family = self.target.partition("/")[0]
        if family == "pypi":
            return {"pypi.release": PackageRelease}
        kinds = {
            "github": "github.release",
            "statuspage": "status.incident",
            "earthquake": "usgs.earthquake",
        }
        return {kinds[family]: SourceUpdate}

    def named_event(self, item: BaseModel | NamedEvent) -> NamedEvent:
        if self.target.startswith("pypi/") and isinstance(item, SourceUpdate):
            if item.source != self.target:
                raise ValueError(f"Invalid source for monitor {self.name}.")
            item = PackageRelease.model_validate(
                {
                    **item.details,
                    "kind": item.kind,
                    "url": item.url,
                    "published_at": item.occurred_at,
                }
            )
        return super().named_event(item)

    async def poll(self, cursor: str | None) -> Batch | None:
        family, _, source = self.target.partition("/")
        async with _client() as client:
            if family == "pypi":
                batch = await poll_releases(cursor, client, project=source)
                if batch is None:
                    return None
                return Batch(
                    batch.cursor,
                    {
                        key: SourceUpdate(
                            source=self.target,
                            kind=release.kind,
                            title=f"{source} {release.version}",
                            occurred_at=release.published_at,
                            details={"project": source, "version": release.version},
                            url=release.url,
                        )
                        for key, release in batch.events.items()
                        if isinstance(release, Release)
                    },
                )

            previous = _snapshots.position(cursor)
            if family == "github":
                url = f"https://api.github.com/repos/{source}/releases?per_page=15"
            elif family == "statuspage":
                url = f"{_STATUS[source]}/api/v2/incidents.json"
            else:
                summary = "4.5" if float(source) >= 4.5 else "all"
                url = f"{_QUAKES}/{summary}_day.geojson"
            result = await snapshot(client, url, previous.etag if previous else None)
            if result is None:
                return None
        body, etag = result
        generated = None
        if family == "github":
            items = await asyncio.to_thread(
                _snapshots.github, self.target, source, body
            )
        elif family == "statuspage":
            items = await asyncio.to_thread(
                _snapshots.incidents, self.target, _STATUS[source], body
            )
        else:
            generated, items = await asyncio.to_thread(
                _snapshots.earthquakes, self.target, body, float(source)
            )
        return _snapshots.changes(
            previous,
            etag,
            items,
            generated=generated,
            chronological=family in {"github", "statuspage"},
        )


def catalog_id(source: Monitor | MCPMonitor) -> str | None:
    """Identify built-ins by implementation, never by a user-provided name alone."""
    if isinstance(source, NpmReleases):
        return f"npm/{source.package}"
    if isinstance(source, _CatalogMonitor):
        return source.target
    return None
