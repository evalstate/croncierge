"""Trusted monitor declarations shared by a broker and its Dagster workers."""

import asyncio
import logging
import os
import runpy
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from importlib import import_module
from pathlib import Path
from typing import Any

import httpx2

from ._http import _retry_delay
from ._polls import marker
from .definitions import Definition, MonitorType
from .events import producer_event
from .monitors import MCPMonitor, Monitor, failure
from .postgres import PostgresStore
from .sqlite import SQLiteStore, SQLStore
from .weather import rain

WORKER_REQUIRED = (
    "Load your own monitors with WebMonitors(module=...) so Dagster workers can import them. "
    "Use scheduler='local' for an in-process test."
)

logger = logging.getLogger(__name__)


def worker_store() -> SQLStore:
    """Workers must never initialize an empty database on a misconfigured host."""
    dsn = os.getenv("CRONCIERGE_POSTGRES_DSN")
    path = os.getenv("CRONCIERGE_DB")
    if dsn and path:
        raise ValueError("Choose one Croncierge database.")
    if dsn:
        return PostgresStore(dsn, existing=True)
    if not path or not Path(path).expanduser().is_absolute():
        raise ValueError("Set CRONCIERGE_DB to the absolute broker database path.")
    return SQLiteStore(Path(path).expanduser(), existing=True)


def declarations(
    module: str | None,
) -> tuple[tuple[MonitorType[Any], ...], tuple[Monitor | MCPMonitor, ...]]:
    """Only the operator may select a module. A monitor's settings never supply imports."""
    if not module:
        return (), ()
    try:
        if module.endswith(".py"):
            path = Path(module)
            if not path.is_file():
                raise FileNotFoundError
            # Run just this operator-selected file. Do not add its directory to
            # the import path of the broker or any of the other checks.
            exports = runpy.run_path(str(path), run_name="croncierge_monitors")
        else:
            exports = vars(import_module(module))
        types = tuple(exports.get("monitor_types", ()))
        monitors = tuple(exports.get("monitors", ()))
    except Exception as error:  # noqa: BLE001 - never include configuration secrets
        raise ValueError(
            f"Cannot load the operator's monitor module ({type(error).__name__}). "
            "Check the module, its dependencies and its environment."
        ) from None
    if not (types or monitors) or not (
        all(isinstance(item, MonitorType) for item in types)
        and all(isinstance(item, (Monitor, MCPMonitor)) for item in monitors)
    ):
        raise ValueError("A monitor module must export monitor_types or monitors.")
    return types, monitors


def resolve(
    feed: Definition,
    monitor_types: Sequence[MonitorType[Any]],
    monitors: Sequence[Monitor],
) -> Monitor:
    if public := feed.public_source:
        source, seconds = public
        return source.producer(name=feed.name, seconds=seconds)
    if feed.type == "installed":
        return {item.name: item for item in monitors}[feed.name]
    factory = {item.name: item for item in (*monitor_types, rain)}[feed.type]
    settings = factory.config_model.model_validate(feed.config, extra="forbid")
    producer = factory.build(settings)
    if not isinstance(producer, Monitor):
        raise TypeError("A worker can only run a Monitor.")
    return producer


async def check(
    store: SQLStore,
    feed: Definition,
    cursor: str | None,
    *,
    monitor_types: Sequence[MonitorType[Any]] = (),
    monitors: Sequence[Monitor] = (),
    environment: bool = False,
) -> bool:
    """One read. Commit the events, checkpoint and backoff in one transaction."""
    items = {}
    position = cursor
    retry_after = 0.0
    reason = None
    done = False
    try:
        if environment and not feed.public_source and feed.type != rain.name:
            from .web_monitors import worker_types

            # The operator's own type of the same name wins.
            own, found = declarations(os.getenv("CRONCIERGE_MONITORS_MODULE"))
            monitors = [each for each in found if isinstance(each, Monitor)]
            monitor_types = (*worker_types(), *own)
        source = resolve(feed, monitor_types, monitors)
        async with asyncio.timeout(source.timeout):
            batch = await source.read(cursor)
        if batch is not None:
            items = {
                key: producer_event(feed, source, data)
                for key, data in batch.events.items()
            }
            position = batch.cursor
            done = batch.done
    except Exception as error:  # noqa: BLE001 - upstream diagnostics can contain secrets
        reason = failure(error)
        logger.warning("Monitor %s failed (%s).", feed.name, reason)
        delay = (
            _retry_delay(error.response, 0)
            if isinstance(error, httpx2.HTTPStatusError)
            else 0
        )
        retry_after = time.time() + delay
    saved = store.record(
        feed,
        items,
        previous=cursor,
        position=position,
        now=datetime.now(UTC),
        poll_retry_after=retry_after,
        poll_error=reason,
        done=done,
    )
    if saved and (items or done) and isinstance(store, SQLiteStore):
        marker(store).touch(mode=0o600)
    return saved and not retry_after
