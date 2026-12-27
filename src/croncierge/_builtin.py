"""The amenities every server offers unless the operator turns them off."""

from collections.abc import Callable

from .amenities import Amenity

AMENITIES: dict[str, Callable[[], Amenity]] = {}
