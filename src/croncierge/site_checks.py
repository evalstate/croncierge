"""Checks of public HTTPS pages that need no model."""

from __future__ import annotations

import asyncio
import json
import re
import socket
import zlib
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Annotated, Any, Literal, NamedTuple, Self
from urllib.parse import urljoin

import httpx2
from fastmcp.server.auth import ssrf
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from . import _articles, _snapshots
from ._http import PublicMonitor
from .catalog import STATUS_SERVICES, Interval, interval_seconds, resolve_source
from .definitions import MonitorType
from .monitors import Batch, Monitor, MonitorError, NamedEvent, SourceUpdate

# A public DNS name. FastMCP checks where it leads before every request.
_HOST = re.compile(
    r"(?:[a-z0-9_](?:[a-z0-9_-]{0,61}[a-z0-9_])?\.)+[a-z][a-z0-9-]{1,62}"
)

_MAX_REDIRECTS = 10


def _address(url: str) -> httpx2.URL:
    """A public HTTPS address, encoded as it's sent. The fragment never leaves a browser."""
    try:
        parsed = httpx2.URL(url).copy_with(fragment=None)
    except httpx2.InvalidURL:
        parsed = httpx2.URL()
    host = parsed.raw_host.decode()
    if (
        parsed.scheme != "https"
        or parsed.userinfo
        or not (parsed.port is None or 0 < parsed.port < 65536)
        or len(host) > 253
        or not _HOST.fullmatch(host)
        or host.endswith((".localhost", ".local"))
    ):
        raise ValueError("Use a public HTTPS address without a username or password.")
    return parsed


def _origin(url: str) -> str:
    return f"https://{_address(url).netloc.decode()}"


def _safe_path(path: str) -> bool:
    return not re.search(
        r"%(?![0-9a-f]{2})|%(?:2f|5c|2e|0[0-9a-f])", path, re.IGNORECASE
    ) and not any(part in {".", ".."} for part in path.split("/"))


def _path(url: str) -> str:
    return _address(url).raw_path.decode().partition("?")[0]


class _WebConfig(BaseModel):
    model_config = ConfigDict(
        extra="forbid", strict=True, allow_inf_nan=False, hide_input_in_errors=True
    )
    url: str = Field(
        max_length=2048,
        description="Public HTTPS address. Everyone who can use this server can see it, so leave out secrets.",
        examples=["https://status.example.com/health"],
    )
    every: Interval = "5m"

    @field_validator("url")
    @classmethod
    def public_url(cls, value: str) -> str:
        _origin(value)
        return value


class UptimeConfig(_WebConfig):
    """Emit uptime.down on a failed GET check, including the first, and uptime.up on recovery."""

    expect: Annotated[int, Field(ge=200, le=599)] | Literal["not 404"] = Field(
        default=200,
        description="An exact HTTP status or 'not 404' (even 500 qualifies).",
    )


class JSONConfig(_WebConfig):
    """Emit json.matched when a JSON field equals the target, including on the first check, and json.cleared when it stops matching."""

    path: str = Field(
        pattern=r"^(/[A-Za-z0-9_.-]+)+$",
        max_length=128,
        description="Slash-separated object keys, e.g. /status/indicator.",
    )
    equals: Annotated[str, Field(max_length=512)] | bool | int | float


class ArticlesConfig(_WebConfig):
    """Emit article.published for new RSS 2.0, Atom, or flat sitemap entries.
    The first check records a quiet baseline.
    """

    url: str = Field(
        max_length=2048,
        description="Public HTTPS address of the RSS, Atom, or sitemap file.",
        examples=["https://blog.github.com/feed/"],
    )
    path_prefix: str = Field(
        default="/",
        pattern=r"^/[a-zA-Z0-9._~/+%-]*$",
        max_length=512,
        description="Only include links whose path starts with this prefix.",
    )


@dataclass(frozen=True)
class _Articles(PublicMonitor):
    config: ArticlesConfig = field(kw_only=True)
    allowed: frozenset[str] | None = field(kw_only=True)

    def _accept(self, url: str) -> bool:
        if len(url) > 2048:
            return False
        try:
            origin = _origin(url)
        except ValueError:
            return False
        path = _path(url)
        return (
            _safe_path(path)
            and (self.allowed is None or origin in self.allowed)
            and path.startswith(self.config.path_prefix)
        )

    async def poll(self, cursor: str | None) -> Batch | None:
        page = await _fetch(
            self.config.url, limit=2 * 1024 * 1024, allowed=self.allowed
        )
        return await asyncio.to_thread(
            _articles.changes, page.body, cursor, self._accept
        )


class StatuspageConfig(BaseModel):
    """Watch the incidents of a service from the list, or of any public Statuspage site.
    The first check records a quiet baseline.
    """

    model_config = _WebConfig.model_config
    service: (
        Annotated[str, Field(json_schema_extra={"enum": list(STATUS_SERVICES)})] | None
    ) = Field(
        default=None,
        description="A service whose address Croncierge knows. Choose this or url.",
        examples=["github"],
        exclude_if=lambda value: value is None,
    )
    url: str | None = Field(
        default=None,
        max_length=2048,
        description="Address of any other Statuspage site, without a path.",
        examples=["https://status.twilio.com"],
        exclude_if=lambda value: value is None,
    )
    every: Interval = "2m"

    @field_validator("service")
    @classmethod
    def known_service(cls, value: str | None) -> str | None:
        if value is not None and value not in STATUS_SERVICES:
            raise ValueError(
                "Choose a service listed in the schema of create_statuspage_monitor."
            )
        return value

    @field_validator("url")
    @classmethod
    def origin_only(cls, value: str | None) -> str | None:
        if value is None:
            return None
        origin = _origin(value)
        if str(_address(value)).rstrip("/") != origin:
            raise ValueError("Provide the Statuspage origin without a path.")
        return origin

    @model_validator(mode="after")
    def one_site(self) -> Self:
        if (self.service is None) == (self.url is None):
            raise ValueError("Choose either service or url.")
        return self


class UptimeChange(BaseModel):
    url: str
    status_code: int | None = Field(
        description="Null on a failed connection or timeout."
    )


class ConditionChange(BaseModel):
    url: str
    matched: bool


class _Position(BaseModel):
    confirmed: bool | None = None
    sequence: int = 0


class _Page(NamedTuple):
    status: int
    url: str  # where any redirects ended
    mime: str = ""
    body: bytes = b""


async def _fetch(
    url: str,
    *,
    status_only: bool = False,
    limit: int = 256 * 1024,
    allowed: frozenset[str] | None = None,
) -> _Page:
    """Read a public page. Each redirect gets the same checks as the first address."""
    try:
        async with asyncio.timeout(20):
            for _ in range(_MAX_REDIRECTS + 1):
                page = await _read(url, status_only=status_only, limit=limit)
                if isinstance(page, _Page):
                    return page
                url = page
                try:
                    origin = _origin(url)
                    readable = allowed is None or origin in allowed
                except ValueError:
                    readable = False
                if not readable:
                    raise MonitorError(
                        "The page redirects to an address that this monitor can't read."
                    )
            raise MonitorError("The page redirects too many times.")
    except ssrf.SSRFError as error:
        if isinstance(error.__cause__, socket.gaierror):
            raise httpx2.ConnectError("DNS lookup failed.") from None
        raise ValueError("Could not verify a public destination.") from None


async def _read(url: str, *, status_only: bool, limit: int) -> _Page | str:
    """Read one address, or return where it redirects."""
    # Pin the validated IP and original TLS name. Avoid proxy and cookie inheritance.
    address = _address(url)
    target = await ssrf.validate_url(str(address))
    if target.proxy_url or not target.resolved_ips:
        raise ValueError("Web checks require direct DNS pinning.")
    ip = ssrf.format_ip_for_url(target.resolved_ips[0])
    async with (
        httpx2.AsyncClient(
            trust_env=False, timeout=10, follow_redirects=False
        ) as client,
        client.stream(
            "GET",
            f"https://{ip}:{target.port}{address.raw_path.decode()}",
            headers={"Host": address.netloc.decode(), "Accept-Encoding": "gzip"},
            extensions={"sni_hostname": target.hostname},
        ) as response,
    ):
        if status_only:
            return _Page(response.status_code, url)
        if response.has_redirect_location:
            return urljoin(url, response.headers["location"])
        response.raise_for_status()
        encoding = response.headers.get("content-encoding", "identity").lower()
        if encoding not in {"identity", "gzip", "x-gzip"}:
            raise MonitorError(f"The page uses an unsupported encoding, {encoding}.")
        # Decompress here to stop at the limit, however small the page looks on the wire.
        unzip = None if encoding == "identity" else zlib.decompressobj(31)
        body = bytearray()
        async for chunk in response.aiter_raw():
            if unzip:
                chunk = unzip.decompress(chunk, limit - len(body) + 1)
            if len(body) + len(chunk) > limit:
                raise MonitorError(f"The page is larger than {limit // 1024:,} KiB.")
            body.extend(chunk)
        if unzip and not unzip.eof:
            raise ValueError("The compressed page is incomplete.")
        mime = response.headers.get("content-type", "").partition(";")[0]
        return _Page(response.status_code, url, mime.strip().lower(), bytes(body))


def _matches(config: JSONConfig, body: bytes) -> bool:
    try:
        value = json.loads(body)
    except RecursionError:
        raise ValueError("JSON nesting is too deep.") from None
    for part in config.path[1:].split("/"):
        if not isinstance(value, dict) or part not in value:
            raise ValueError("JSON field is missing.")
        value = value[part]
    if type(value) is not type(config.equals):
        raise ValueError("JSON field has an unexpected type.")
    return value == config.equals


@dataclass(frozen=True)
class _Statuspage(PublicMonitor):
    origin: str = field(kw_only=True)
    allowed: frozenset[str] | None = field(kw_only=True)

    async def poll(self, cursor: str | None) -> Batch | None:
        page = await _fetch(
            self.origin + "/api/v2/incidents.json",
            limit=4 * 1024 * 1024,
            allowed=self.allowed,
        )
        items = _snapshots.incidents(self.name, self.origin, page.body)
        return _snapshots.changes(
            _snapshots.position(cursor), None, items, chronological=True
        )


@dataclass(frozen=True)
class _SiteCheck(PublicMonitor):
    config: UptimeConfig | JSONConfig = field(kw_only=True)
    allowed: frozenset[str] | None = field(kw_only=True)

    async def poll(self, cursor: str | None) -> Batch | None:
        pos = _Position.model_validate_json(cursor) if cursor else _Position()
        config = self.config
        if isinstance(config, UptimeConfig):
            try:
                status = (await _fetch(config.url, status_only=True)).status
            except (httpx2.TransportError, TimeoutError):
                status = None
            current = (
                status is not None and status != 404
                if config.expect == "not 404"
                else status == config.expect
            )
            event = NamedEvent(
                "uptime.up" if current else "uptime.down",
                UptimeChange(url=config.url, status_code=status),
            )
        else:
            page = await _fetch(config.url, allowed=self.allowed)
            current = _matches(config, page.body)
            event = NamedEvent(
                "json.matched" if current else "json.cleared",
                ConditionChange(url=config.url, matched=current),
            )
        previous, pos.confirmed = pos.confirmed, current
        if previous is None:
            # Uptime alerts on failure. Other conditions alert on a match.
            previous = isinstance(config, UptimeConfig)
        if previous == current:
            return Batch(pos.model_dump_json())
        pos.sequence += 1
        return Batch(pos.model_dump_json(), {str(pos.sequence): event})


def origins_of(sites: Iterable[str]) -> frozenset[str]:
    """Check an operator's list of sites, which are exact public HTTPS origins."""
    allowed = frozenset(sites)
    try:
        exact = bool(allowed) and all(_origin(url) == url for url in allowed)
    except ValueError:
        exact = False
    if not exact:
        raise ValueError(
            "Supply HTTPS origins without paths, e.g. https://status.example.com."
        )
    return allowed


def site_check_types(
    sites: Iterable[str] | None = None,
) -> tuple[MonitorType[Any], ...]:
    """Checks of any public HTTPS page, or only of these origins."""
    allowed = None if sites is None else origins_of(sites)

    def build(
        config: UptimeConfig | JSONConfig | StatuspageConfig | ArticlesConfig,
    ) -> Monitor:
        if isinstance(config, StatuspageConfig) and config.service:
            source = resolve_source(f"statuspage/{config.service}")
            return source.producer(
                name="statuspage", seconds=interval_seconds(config.every)
            )
        assert config.url is not None
        if allowed is not None and _origin(config.url) not in allowed:
            raise ValueError("This server doesn't allow checks of that site.")
        if isinstance(config, ArticlesConfig):
            return _Articles(
                "articles",
                every=interval_seconds(config.every),
                config=config,
                allowed=allowed,
                events={"article.published": _articles.Article},
            )
        if isinstance(config, StatuspageConfig):
            return _Statuspage(
                "statuspage",
                every=interval_seconds(config.every),
                origin=config.url,
                allowed=allowed,
                events={"status.incident": SourceUpdate},
            )
        if isinstance(config, UptimeConfig):
            name = "uptime"
            events = {"uptime.up": UptimeChange, "uptime.down": UptimeChange}
        else:
            name = "json"
            events = {"json.matched": ConditionChange, "json.cleared": ConditionChange}
        return _SiteCheck(
            name,
            every=interval_seconds(config.every),
            events=events,
            config=config,
            allowed=allowed,
        )

    return (
        MonitorType("uptime", UptimeConfig, build, cadence_field="every"),
        MonitorType("json", JSONConfig, build, cadence_field="every"),
        MonitorType("articles", ArticlesConfig, build, cadence_field="every"),
        MonitorType("statuspage", StatuspageConfig, build, cadence_field="every"),
    )
