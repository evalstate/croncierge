"""The amenities every server offers unless the operator turns them off."""

from collections.abc import Callable

from .amenities import Amenity
from .message_board import MessageBoard
from .task_board import task_board

AMENITIES: dict[str, Callable[[], Amenity]] = {
    "messages": MessageBoard,
    "tasks": task_board,
}
