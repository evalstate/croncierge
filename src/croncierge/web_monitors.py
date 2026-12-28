"""Watch the web: with code, with a decision model, or with an agent that browses."""

import json
import os
from collections.abc import Iterable, Sequence
from copy import copy
from pathlib import Path
from typing import Annotated, Any

from pydantic import Field

from ._ai import installed
from ._producers import declarations
from .agent_monitors import agent_monitor_type
from .amenities import Amenity
from .decision_monitors import decision_monitor_type
from .definitions import PUBLIC_TYPES, MonitorType, Producer
from .events import Event, Names
from .site_checks import site_check_types
from .weather import rain

# Scheduled checks run in another process, which reads the operator's limits here.
LIMITS = "CRONCIERGE_WEB_MONITORS"


class WebMonitors(Amenity):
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
        min_every: str = "15m",
        max_turns: int = 20,
        ai: Any = None,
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
            min_every: The shortest interval between an agent monitor's checks.
            max_turns: The most model turns one agent check may take.
            ai: A Dagster AI client that sets default models or limits the choice. Checks
                have to run in this process to use it, with scheduler="local".
        """
        super().__init__("web-monitors", retention=None, follow="monitors")
        self.filter(_of_kinds)
        limits = {
            "sites": None if sites is None else sorted(sites),
            "min_every": min_every,
            "max_turns": max_turns,
        }
        self._worker_env = {LIMITS: json.dumps(limits)}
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
        if ai is not None:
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
        decision_monitor_type(ai, sites=limits["sites"]),
        agent_monitor_type(
            ai, min_every=limits["min_every"], max_turns=limits["max_turns"]
        ),
    )
    checks = site_check_types(limits["sites"])
    return (*checks, *models) if ai is not None or installed() else checks


def worker_types() -> tuple[MonitorType[Any], ...]:
    """The same types in a process that runs scheduled checks."""
    limits = json.loads(os.getenv(LIMITS) or "{}")
    defaults = {"sites": None, "min_every": "15m", "max_turns": 20}
    return _ready_made(defaults | limits)
