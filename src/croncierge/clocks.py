"""Wake agents up at a time, once or on a schedule."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from ._details import Details, Limit, Offset, Status, Summary
from ._named import DELETES, READS, NamedPlugin
from .definitions import ClockConfig
from .events import CLOCK_FIRED, ClockFired
from .models import Context, Topic
from .monitors import Clock

INSTRUCTIONS = """A time: create_clock. Put what to do then in note."""


class Clocks(NamedPlugin):
    """Wake agents up at a time, once or on a schedule."""

    noun = "clock"
    _keeps_records = False

    def __init__(self, clocks: Sequence[Clock] = ()) -> None:
        """
        Args:
            clocks: Clocks to start with the server. Agents can create more.
        """
        super().__init__(
            "clocks", instructions=INSTRUCTIONS, retention=None, follow="clocks"
        )
        # The store fires clocks, so there is no timer here.
        self._declared = tuple(clocks)
        self.event(CLOCK_FIRED)(ClockFired)
        self._offers({"clock": ClockConfig})
        self.tool(self.list_clocks, annotations=READS)
        self.tool(self.get_clock, annotations=READS, output_schema=None)
        self.tool(self.update_clock, output_schema=None)
        self.tool(self.delete_clock, annotations=DELETES)

    def add_clock(self, clock: Clock) -> Clock:
        """Start a clock with the server, and return the same one, ready for use."""
        return self._add(clock)

    async def create_clock(
        self,
        name: str,
        when: str,
        *,
        timezone: str | None = None,
        start: str | None = None,
        stop_at: str | None = None,
        note: str = "",
        context: Context | None = None,
        preview: bool = False,
    ) -> Details:
        """Start a clock, with when as "in 20m", "every 5m", an ISO time, or cron."""
        config = {
            "when": when,
            "timezone": timezone,
            "start": start,
            "stop_at": stop_at,
            "note": note,
            "context": context or {},
        }
        return await self._create(
            name=name, type="clock", config=config, preview=preview
        )

    async def list_clocks(
        self, status: Status | None = None, limit: Limit = 50, offset: Offset = 0
    ) -> list[Summary]:
        """List the clocks alphabetically, with the time each one fires next."""
        return await self._list(status, limit, offset)

    async def get_clock(self, name: Topic) -> Details:
        """Show a clock's settings, its next times, and the subscription to make."""
        return await self._get(name)

    async def update_clock(
        self,
        name: Topic,
        config: dict[str, Any] | None = None,
        paused: bool | None = None,
        snooze_until: str | None = None,
    ) -> Details:
        """Change, pause, resume, or snooze a clock. Pass only what changes in config,
        such as {"when":"every 10m"}. A new time recomputes the ones after it. Snooze to
        a delay like 'in 1h' or an ISO time, then the clock goes on as before."""
        return await self._update(
            name, config=config, paused=paused, snooze_until=snooze_until
        )

    async def delete_clock(self, name: Topic) -> bool:
        """Stop a clock. False if there is none."""
        return await self._delete(name)
