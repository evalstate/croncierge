"""The amenities every server offers unless the operator turns them off."""

from collections.abc import Callable

from .activity import Activity
from .amenities import Amenity
from .definitions import PUBLIC_TYPES
from .events import CLOCK_FIRED, ClockFired
from .message_board import MessageBoard
from .task_board import task_board
from .weather import rain


class Clocks(Amenity):
    """Callbacks at a time. Each clock is a feed, and the store fires it."""

    _creates = frozenset({"clock"})
    _keeps_records = False

    def __init__(self) -> None:
        super().__init__("clocks")
        self.event(CLOCK_FIRED)(ClockFired)


class Feeds(Amenity):
    """Feeds that agents can point at a source. Their events arrive as feed.event."""

    _creates = frozenset({*PUBLIC_TYPES, rain.name, "ai"})
    _keeps_records = False

    def __init__(self) -> None:
        super().__init__("feeds")


AMENITIES: dict[str, Callable[[], Amenity]] = {
    "activity": Activity,
    "clocks": Clocks,
    "feeds": Feeds,
    "messages": MessageBoard,
    "tasks": task_board,
}
