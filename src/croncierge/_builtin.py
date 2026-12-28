"""The amenities every server offers unless the operator turns them off."""

from collections.abc import Callable, Sequence

from .activity import Activity
from .amenities import Amenity
from .events import CLOCK_FIRED, ClockFired
from .message_board import Messages
from .monitors import Clock
from .pings import Pings
from .task_board import Tasks
from .web_monitors import WebMonitors


class Clocks(Amenity):
    """Wake agents up at a time, once or on a schedule."""

    _creates = frozenset({"clock"})
    _keeps_records = False

    def __init__(self, clocks: Sequence[Clock] = ()) -> None:
        """
        Args:
            clocks: Clocks to start with the server. Agents can create more.
        """
        super().__init__("clocks", retention=None, follow="clocks")
        # The store fires clocks, so there is no timer here.
        self._declared = tuple(clocks)
        self.event(CLOCK_FIRED)(ClockFired)


AMENITIES: dict[str, Callable[[], Amenity]] = {
    "activity": Activity,
    "clocks": Clocks,
    "messages": Messages,
    "pings": Pings,
    "tasks": Tasks,
    "web-monitors": WebMonitors,
}
