"""Dagster code location for the active monitors in one Croncierge broker."""

import dagster as dg

from ._components import MonitorComponent, definitions, snapshot

__all__ = ["MonitorComponent", "defs"]


@dg.definitions
def defs() -> dg.Definitions:
    """Load the broker's current job and trigger for each active monitor."""
    return definitions(snapshot())
