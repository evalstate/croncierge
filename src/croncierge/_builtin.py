"""The amenities every server offers unless the operator turns them off."""

from collections.abc import Callable

from .activity import Activity
from .amenities import Amenity
from .definitions import PUBLIC_TYPES
from .events import CLOCK_FIRED, ClockFired
from .message_board import Messages
from .task_board import Tasks
from .weather import rain
from .web_monitors import WebMonitors


class Clocks(Amenity):
    """Callbacks at a time. Each clock is a feed, and the store fires it."""

    _creates = frozenset({"clock"})
    _keeps_records = False

    def __init__(self) -> None:
        super().__init__("clocks", follow="clocks")
        self.event(CLOCK_FIRED)(ClockFired)


class Sources(Amenity):
    """Checks of public sources that need no model, such as package releases."""

    _creates = frozenset({*PUBLIC_TYPES, rain.name})
    _keeps_records = False

    def __init__(self) -> None:
        super().__init__("sources")


AMENITIES: dict[str, Callable[[], Amenity]] = {
    "activity": Activity,
    "clocks": Clocks,
    "messages": Messages,
    "tasks": Tasks,
    "web-monitors": WebMonitors,
}
