"""Watch the web: with code, with a decision model, or with an agent that browses."""

import json
import os
from collections.abc import Iterable, Sequence
from copy import copy
from importlib import import_module
from pathlib import Path
from typing import Annotated, Any

from pydantic import Field

from ._ai import installed
from ._producers import declarations
from .agent_monitors import agent_monitor_type
from .decision_monitors import (
    MAX_LINKS,
    MAX_NEW_LINKS,
    MAX_PAGE_BYTES,
    MAX_PAGE_TEXT,
    decision_monitor_type,
)
from .definitions import PUBLIC_TYPES, MonitorType, Producer
from .events import Event, Names
from .plugins import Plugin
from .site_checks import site_check_types
from .weather import rain

# Scheduled checks run in another process, which reads the operator's settings here.
LIMITS = "CRONCIERGE_WEB_MONITORS"
_OF_AGENTS = ("min_every", "max_turns", "agent_retries")


class WebMonitors(Plugin):
    """Let agents watch the web. Ready-made monitors check releases, incidents, weather,
    articles and pages with code alone. A decision monitor reads one page and asks a model
    a yes/no question about it. An agent monitor gives an agent a task to browse for."""

    _keeps_records = False
    _loaded: frozenset[str] = frozenset()

    @property
    def sends_events(self) -> bool:
        """Each monitor brings its own event types."""
        return True

    def __init__(
        self,
        monitors: Sequence[Producer] = (),
        *,
        types: Sequence[MonitorType[Any]] = (),
        module: str | Path | None = None,
        sites: Iterable[str] | None = None,
        min_every: str | None = None,
        ai: Any = None,
        max_turns: int | None = None,
        agent_retries: int | None = None,
        max_page_text: int = MAX_PAGE_TEXT,
        max_page_bytes: int = MAX_PAGE_BYTES,
        max_links: int = MAX_LINKS,
        max_new_links: int = MAX_NEW_LINKS,
    ) -> None:
        """
        Args:
            monitors: Monitors of your own to start with the server.
            types: More kinds of monitor for agents to create. One with the name of a
                ready-made kind replaces it.
            module: A Python file or module that exports monitors or monitor_types.
                Scheduled checks run in another process, which imports them from here.
            sites: The only sites that monitors with an address may read, such as
                https://news.ycombinator.com. By default they can read any public page.
                Agent monitors browse with their provider's tools, so this doesn't
                limit them.
            min_every: The shortest interval between an agent monitor's checks. By default
                it's up to whoever creates the monitor.
            ai: A Dagster AI client, dagster_ai.AI(...), with your own settings for
                decision and agent monitors, such as models, timeout, retries, fallbacks,
                threshold and max_tokens. A subclass has to run in this process, with
                scheduler="local". Your own Dagster deployment doesn't get these
                settings. Put them in a module that its workers import.
            max_turns: Dagster AI's max_turns for every agent monitor.
            agent_retries: Dagster AI's agent_retries for every agent monitor.
            max_page_text: The most characters of text that a decision monitor reads from
                a page. A longer page fails the check.
            max_page_bytes: The largest page that a decision monitor downloads.
            max_links: The most links that a decision monitor follows on one page.
            max_new_links: How many new links a decision monitor asks its model about in
                one check. The rest wait for the next one.
        """
        super().__init__("web-monitors", retention=None, follow="monitors")
        self.filter(_of_kinds)
        limits = {
            "sites": None if sites is None else sorted(sites),
            "min_every": min_every,
            "max_turns": max_turns,
            "agent_retries": agent_retries,
            "max_page_text": max_page_text,
            "max_page_bytes": max_page_bytes,
            "max_links": max_links,
            "max_new_links": max_new_links,
        }
        # Dagster AI's own client is only settings. A subclass can hold live objects.
        plain = ai is not None and type(ai) is import_module("dagster_ai").AI
        saved = {"ai": ai.model_dump(mode="json")} if plain else {}
        self._worker_env = {LIMITS: json.dumps(limits | saved)}
        loaded: tuple[MonitorType[Any], ...] = ()
        self._declared = tuple(monitors)
        if module is not None:
            module = str(module)
            if module.endswith(".py"):
                module = str(Path(module).expanduser().resolve())
            loaded, found = declarations(module)
            self._loaded = frozenset(monitor.name for monitor in found)
            self._declared += tuple(copy(monitor) for monitor in found)
            self._worker_env["CRONCIERGE_MONITORS_MODULE"] = module
        own = (*types, *loaded)
        ready = _ready_made(limits, ai)
        names = {each.name for each in own}
        self._types = (*own, *(each for each in ready if each.name not in names))
        # These hold objects that only exist in this process.
        self._inline = frozenset(each.name for each in types)
        if ai is not None and not plain:
            self._inline |= {"decision", "agent"} - names
        self._creates = frozenset(
            {*PUBLIC_TYPES, rain.name, *(each.name for each in self._types)}
        )


def _of_kinds(
    event: Event,
    kinds: Annotated[
        Names | None,
        Field(description="Only events with one of these in payload.kind."),
    ] = None,
) -> bool | None:
    return False if kinds and event.payload.get("kind") not in kinds else None


def _ready_made(limits: dict[str, Any], ai: Any = None) -> tuple[MonitorType[Any], ...]:
    # Check the limits even where Dagster AI isn't available, as on Python 3.14.
    models = (
        decision_monitor_type(
            ai, **{k: v for k, v in limits.items() if k not in _OF_AGENTS}
        ),
        agent_monitor_type(ai, **{k: v for k, v in limits.items() if k in _OF_AGENTS}),
    )
    checks = site_check_types(limits["sites"])
    return (*checks, *models) if ai is not None or installed() else checks


def worker_types() -> tuple[MonitorType[Any], ...]:
    """The same types in a process that runs scheduled checks."""
    limits = json.loads(os.getenv(LIMITS) or "{}")
    settings = limits.pop("ai", None)
    ai = import_module("dagster_ai").AI(**settings) if settings else None
    return _ready_made({"sites": None} | limits, ai)
