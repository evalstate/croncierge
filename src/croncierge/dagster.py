"""Dagster code location for the active monitors in one Croncierge broker."""

import asyncio
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import dagster as dg

from ._components import MonitorComponent, definitions, snapshot
from ._producers import check, resolve, worker_store
from ._state import MonitorLibrary
from .definitions import MonitorType
from .monitors import Monitor
from .sqlite import SQLiteStore, SQLStore

__all__ = ["MonitorComponent", "MonitorLibrary", "defs", "monitor_sensor"]


@dg.definitions
def defs() -> dg.Definitions:
    """Load the broker's current job and trigger for each active monitor."""
    return definitions(snapshot())


def monitor_sensor(
    database: str | Path | None = None,
    *,
    monitor_types: Sequence[MonitorType[Any]] = (),
    monitors: Sequence[Monitor] = (),
):
    """Legacy shared sensor for an existing deployment. Use defs for a run per monitor."""
    path = Path(database).expanduser().resolve() if database else None

    async def evaluate(store: SQLStore) -> str:
        due = store.due_polls(time.time(), limit=16)
        results = await asyncio.gather(
            *(
                check(store, f, c, lambda f: resolve(f, monitor_types, monitors))
                for f, c in due
            ),
            return_exceptions=True,
        )
        errors = sum(isinstance(result, BaseException) for result in results)
        if errors:
            raise RuntimeError(f"Failed to persist or signal {errors} sensor checks.")
        return f"{len(due)} due, {results.count(True)} successful."

    @dg.sensor(
        minimum_interval_seconds=15, default_status=dg.DefaultSensorStatus.RUNNING
    )
    def croncierge_monitors():
        store = SQLiteStore(path, existing=True) if path else worker_store()
        with store.own_timer(suffix=".poll.lock"):
            return dg.SkipReason(asyncio.run(evaluate(store)))

    return croncierge_monitors
