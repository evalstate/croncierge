"""Watch the web, with a decision model or with an agent that browses for itself."""

import json
import os
from collections.abc import Iterable
from typing import Annotated, Any

from pydantic import Field

from ._ai import installed
from .agent_monitors import agent_monitor_type
from .amenities import Amenity
from .decision_monitors import decision_monitor_type
from .definitions import FeedType
from .events import Event, Names

# Scheduled checks run in another process, which reads the operator's limits here.
LIMITS = "CRONCIERGE_WEB_MONITORS"


class WebMonitors(Amenity):
    """Let agents watch the web. A decision monitor reads one page and asks a model a
    yes/no question about it. An agent monitor gives an agent a task to browse for."""

    _creates = frozenset({"decision", "agent"})
    _keeps_records = False

    @property
    def sends_events(self) -> bool:
        """Each monitor brings its own event types."""
        return True

    def __init__(
        self,
        *,
        sites: Iterable[str] | None = None,
        min_every: str = "15m",
        max_turns: int = 20,
        ai: Any = None,
    ) -> None:
        """
        Args:
            sites: The only sites decision monitors may read, such as
                https://news.ycombinator.com. By default they can read any public page.
                Agent monitors browse with their provider's tools, so this doesn't
                limit them.
            min_every: The shortest interval between an agent monitor's checks.
            max_turns: The most model turns one agent check may take.
            ai: A Dagster AI client that sets default models or limits the choice. Checks
                have to run in this process to use it, with scheduler="local".
        """
        super().__init__("web-monitors", follow="monitors")
        self.filter(_of_kinds)
        limits = {
            "sites": None if sites is None else sorted(sites),
            "min_every": min_every,
            "max_turns": max_turns,
        }
        self._in_process = ai is not None
        self._worker_env = {LIMITS: json.dumps(limits)}
        self._types = _types(limits, ai)


def _of_kinds(
    event: Event,
    kinds: Annotated[
        Names | None,
        Field(description="Only events with one of these in payload.kind."),
    ] = None,
) -> bool | None:
    return False if kinds and event.payload.get("kind") not in kinds else None


def _types(limits: dict[str, Any], ai: Any = None) -> tuple[FeedType[Any], ...]:
    # Check the limits even where Dagster AI isn't available, as on Python 3.14.
    types = (
        decision_monitor_type(ai, sites=limits["sites"]),
        agent_monitor_type(
            ai, min_every=limits["min_every"], max_turns=limits["max_turns"]
        ),
    )
    return types if ai is not None or installed() else ()


def worker_types() -> tuple[FeedType[Any], ...]:
    """The same types in a process that runs scheduled checks."""
    limits = json.loads(os.getenv(LIMITS) or "{}")
    defaults = {"sites": None, "min_every": "15m", "max_turns": 20}
    return _types(defaults | limits)
