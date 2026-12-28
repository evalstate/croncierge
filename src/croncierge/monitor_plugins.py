"""Watch the web in three ways: ask a model about a page, send an agent, or run code."""

import asyncio
import json
import os
from collections.abc import Iterable, Sequence
from copy import copy
from pathlib import Path
from typing import Annotated, Any, ClassVar, TypeVar

from pydantic import Field

from ._ai import installed, missing_key, reads_keys
from ._details import Details, Limit, Offset, Status, Summary
from ._named import DELETES, READS, NamedPlugin
from ._producers import declarations
from .agent_monitors import agent_monitor_type
from .decision_monitors import (
    MAX_LINKS,
    MAX_NEW_LINKS,
    MAX_PAGE_BYTES,
    MAX_PAGE_TEXT,
    decision_monitor_type,
)
from .definitions import CODE_MONITORS, PUBLIC_TYPES, EventCount, MonitorType, Producer
from .events import Event, Names
from .markets import stock_monitor_type
from .models import Topic
from .site_checks import site_check_types
from .weather import rain
from .x_posts import x_monitor_type

Watching = TypeVar("Watching", bound=Producer)
# Set on external Dagster workers, which don't have the server's settings.
LIMITS = "CRONCIERGE_WEB_MONITORS"
_OF_AGENTS = ("min_every", "max_turns", "agent_retries")


class MonitorPlugin(NamedPlugin):
    """The tools that every kind of monitor has."""

    noun = "monitor"
    _keeps_records = False
    # What agents call one of these, such as decision.
    _kind: ClassVar[str]

    @property
    def sends_events(self) -> bool:
        """Each monitor brings its own event types."""
        return True

    def __init__(self, instructions: str) -> None:
        super().__init__(
            f"{self._kind}-monitors",
            instructions=instructions,
            retention=None,
            follow="monitors",
        )
        self.filter(_of_kinds)
        what = f"{self._kind} monitor"
        name = what.replace(" ", "_")
        self.tool(
            self.list_monitors,
            name=f"list_{name}s",
            description=f"List the {what}s alphabetically. Look here before you create "
            "one, since someone may already watch the same thing.",
            annotations=READS,
        )
        self.tool(
            self.get_monitor,
            name=f"get_{name}",
            description=f"Show {_a(what)}'s settings, how its checks are going, what its "
            "events contain and the subscription to make.",
            annotations=READS,
            output_schema=None,
        )
        self.tool(
            self.update_monitor,
            name=f"update_{name}",
            description=f"Change, pause or resume {_a(what)}. Pass only what changes in "
            'config, such as {"every":"10m"}. ' + self._stops,
            annotations=None,
            output_schema=None,
        )
        self.tool(
            self.delete_monitor,
            name=f"delete_{name}",
            description=f"Stop {_a(what)}. An event on its way may still arrive. False "
            "if there is none. Pause one that comes with the server.",
            annotations=DELETES,
        )

    _stops: ClassVar[str] = (
        "stop_n counts every event since it was created. stop_at is a delay such as "
        "'in 30d' or an ISO time with a UTC offset."
    )

    async def list_monitors(
        self, status: Status | None = None, limit: Limit = 50, offset: Offset = 0
    ) -> list[Summary]:
        """List these monitors alphabetically."""
        return await self._list(status, limit, offset)

    async def get_monitor(self, name: Topic) -> Details:
        """Show a monitor's settings, how its checks are going, what its events contain
        and the subscription to make."""
        return await self._get(name)

    async def update_monitor(
        self,
        name: Topic,
        config: dict[str, Any] | None = None,
        paused: bool | None = None,
        stop_n: EventCount | None = None,
        stop_at: str | None = None,
    ) -> Details:
        """Change, pause or resume a monitor. Pass only what changes in config."""
        return await self._update(
            name, config=config, paused=paused, stop_n=stop_n, stop_at=stop_at
        )

    async def delete_monitor(self, name: Topic) -> bool:
        """Stop a monitor. An event on its way may still arrive. False if there is none."""
        return await self._delete(name)

    def _offers_types(self, types: Sequence[MonitorType[Any]]) -> None:
        found = {each.name: each for each in types}
        self._offers({k: each.config_model for k, each in found.items()}, found)


class _ModelMonitors(MonitorPlugin):
    """Monitors whose checks need an API key for a model."""

    def __init__(self, instructions: str, ai: Any) -> None:
        super().__init__(instructions)
        self._ai = ai

    async def _create(self, **settings: Any) -> Details:
        await self._has_key(settings["config"] or {}, new=True)
        return await super()._create(**settings)

    async def _update(self, name: str, **changes: Any) -> Details:
        await self._has_key(changes["config"] or {})
        return await super()._update(name, **changes)

    async def _has_key(self, config: dict[str, Any], *, new: bool = False) -> None:
        """Refuse a model that this server has no key for. Each check would fail, and
        the agent that is waiting for an event wouldn't know."""
        model = config.get("model")
        fields = self._models[self._kind].model_fields
        if new and "question" in fields and not config.get("question"):
            return  # Following every new link needs no model.
        if new and model is None:
            model = fields["model"].get_default()
        if not isinstance(model, str) or not self._server._broker.runs_checks:
            return
        if reads_keys(self._ai) and (
            key := await asyncio.to_thread(missing_key, model)
        ):
            raise ValueError(
                f"{key} Then start the server again. Nothing was saved, and this "
                "monitor can't work without it."
            )


class DecisionMonitors(_ModelMonitors):
    """Let agents ask a yes/no question about a page. Each check reads the page and asks
    a model."""

    _kind = "decision"

    def __init__(
        self,
        *,
        ai: Any = None,
        sites: Iterable[str] | None = None,
        max_page_text: int = MAX_PAGE_TEXT,
        max_page_bytes: int = MAX_PAGE_BYTES,
        max_links: int = MAX_LINKS,
        max_new_links: int = MAX_NEW_LINKS,
    ) -> None:
        """
        Args:
            ai: A Dagster AI client, dagster_ai.AI(...), with your own settings, such as
                models, timeout, retries, fallbacks, threshold and max_tokens. Your own
                Dagster deployment doesn't get these settings. Put them in a module that
                its workers import.
            sites: The only sites to read, such as https://news.ycombinator.com. By
                default a monitor can read any public page.
            max_page_text: The most characters of text to read from a page. A longer page
                fails the check.
            max_page_bytes: The largest page to download.
            max_links: The most links to follow on one page.
            max_new_links: How many new links to ask the model about in one check. The
                rest wait for the next one.
        """
        _needs_dagster_ai(ai)
        super().__init__(
            "A yes or no about a page you can name: create_decision_monitor.", ai
        )
        kind = decision_monitor_type(
            ai,
            sites=None if sites is None else sorted(sites),
            max_page_text=max_page_text,
            max_page_bytes=max_page_bytes,
            max_links=max_links,
            max_new_links=max_new_links,
        )
        self._offers_types([kind])

    async def create_monitor(
        self,
        name: str,
        config: dict[str, Any],
        *,
        stop_n: int | None = None,
        stop_at: str | None = None,
        preview: bool = False,
    ) -> Details:
        """Start a monitor, with config such as
        {"url": "https://status.example.com", "question": "Is there an outage?"}."""
        return await self._create(
            name=name,
            type="decision",
            config=config,
            stop_n=stop_n,
            stop_at=stop_at,
            preview=preview,
        )


class AgentMonitors(_ModelMonitors):
    """Let agents hand a search to another agent, which browses the web on a schedule."""

    _kind = "agent"
    _stops = "stop_n and stop_at are in config."

    def __init__(
        self,
        *,
        ai: Any = None,
        min_every: str | None = None,
        max_turns: int | None = None,
        agent_retries: int | None = None,
    ) -> None:
        """
        Args:
            ai: A Dagster AI client, dagster_ai.AI(...), with your own settings, such as
                models, timeout, retries and max_tokens. Your own Dagster deployment
                doesn't get these settings. Put them in a module that its workers import.
            min_every: The shortest interval between a monitor's checks. By default it's
                up to whoever creates the monitor.
            max_turns: Dagster AI's max_turns for every monitor.
            agent_retries: Dagster AI's agent_retries for every monitor.
        """
        _needs_dagster_ai(ai)
        super().__init__(
            "News you would have to search for: create_agent_monitor sends an agent to "
            "find it. Prefer another tool when one fits, since each check runs a model.",
            ai,
        )
        kind = agent_monitor_type(
            ai, min_every=min_every, max_turns=max_turns, agent_retries=agent_retries
        )
        self._offers_types([kind])

    async def create_monitor(
        self, name: str, config: dict[str, Any], *, preview: bool = False
    ) -> Details:
        """Start a monitor, with config such as {"task": "Find new PEPs", "every": "1d"}."""
        return await self._create(
            name=name, type="agent", config=config, preview=preview
        )


class CodeMonitors(MonitorPlugin):
    """Run ordinary Python on a schedule, without a model."""

    _kind = "code"

    def __init__(
        self,
        monitors: Sequence[Producer] = (),
        *,
        types: Sequence[str | MonitorType[Any]] = (),
        module: str | Path | None = None,
        sites: Iterable[str] | None = None,
    ) -> None:
        """
        Args:
            monitors: Monitors to start with the server.
            types: What agents can create: the names of included types, such as "pypi",
                and any MonitorType of your own.
            module: A Python file or module that exports monitors or monitor_types.
                Your own Dagster deployment needs the same module on its workers.
            sites: The only sites that the included types with an address may read, such
                as https://news.ycombinator.com. By default they can read any public page.
        """
        self._declared = tuple(monitors)
        own = [each for each in types if isinstance(each, MonitorType)]
        if module is not None:
            module = str(module)
            if module.endswith(".py"):
                module = str(Path(module).expanduser().resolve())
            loaded, found = declarations(module)
            own += loaded
            self._declared += tuple(copy(monitor) for monitor in found)
        chosen = [each for each in types if isinstance(each, str)]
        for name in chosen:
            if name not in CODE_MONITORS:
                raise ValueError(
                    f"No code monitor is named {name!r}. Choose from "
                    f"{', '.join(CODE_MONITORS)}."
                )
        super().__init__(_watching(chosen, bool(own)))
        included = {each.name: each for each in _included(sites)}
        saved = {CODE_MONITORS[name] for name in chosen}
        kinds = [each for name, each in included.items() if name in saved] + own
        names = [each.name for each in kinds]
        if len(set(names)) < len(names):
            raise ValueError("Two types of monitor have the same name.")
        if "statuspage" in saved:
            # For monitors from when a listed service had a type of its own.
            saved.add("incidents")
        public = {k: model for k, model in PUBLIC_TYPES.items() if k in saved}
        if public:
            # Monitors saved by 0.1.0a1 can have this type, which isn't a tool.
            public["catalog"] = PUBLIC_TYPES["catalog"]
        custom = {each.name: each for each in kinds}
        self._offers(
            public | {k: each.config_model for k, each in custom.items()}, custom
        )

    def add_monitor(self, monitor: Watching) -> Watching:
        """Start a monitor with the server, and return the same one, ready for use."""
        return self._add(monitor)

    async def create_monitor(
        self,
        name: str,
        type: str,
        config: dict[str, Any] | None = None,
        *,
        stop_n: int | None = None,
        stop_at: str | None = None,
        preview: bool = False,
    ) -> Details:
        """Start a monitor of one of this server's types, such as "pypi" with
        {"package": "fastmcp", "every": "10m"}. MCP clients have a tool for each type."""
        return await self._create(
            name=name,
            type=CODE_MONITORS.get(type, type),
            config=config,
            stop_n=stop_n,
            stop_at=stop_at,
            preview=preview,
        )


def _needs_dagster_ai(ai: Any) -> None:
    if ai is None and not installed():
        raise ValueError(
            "Decision and agent monitors need Dagster AI, which works on Python 3.11 to "
            "3.13."
        )


def _a(what: str) -> str:
    return f"an {what}" if what[0] in "aeiou" else f"a {what}"


def _watching(chosen: list[str], own: bool) -> str:
    """Name only the tools this server offers."""
    if not chosen and not own:
        return ""
    line = "A change in a public source: the create_*_monitor tool named after it."
    if "pypi" in chosen:
        line += (
            ' For example, create_pypi_monitor with {"name":"fastmcp-pypi",'
            '"package":"fastmcp","every":"10m"}.'
        )
    return line


def _of_kinds(
    event: Event,
    kinds: Annotated[
        Names | None,
        Field(description="Only events with one of these in payload.kind."),
    ] = None,
) -> bool | None:
    return False if kinds and event.payload.get("kind") not in kinds else None


def _included(sites: Iterable[str] | None) -> tuple[MonitorType[Any], ...]:
    return (*site_check_types(sites), rain, stock_monitor_type(), x_monitor_type())


def worker_types() -> tuple[MonitorType[Any], ...]:
    """Every included type on a team's own Dagster workers, with the limits set there."""
    limits = {"sites": None} | json.loads(os.getenv(LIMITS) or "{}")
    checks = _included(limits["sites"])
    if not installed():
        return checks
    return (
        *checks,
        decision_monitor_type(
            None, **{k: v for k, v in limits.items() if k not in _OF_AGENTS}
        ),
        agent_monitor_type(
            None, **{k: v for k, v in limits.items() if k in _OF_AGENTS}
        ),
    )
