"""Run configured producers independently of connected MCP clients."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import aclosing, asynccontextmanager
from datetime import UTC, datetime

from fastmcp import FastMCP
from fastmcp_events import subscribe_events

from .catalog import catalog_id
from .definitions import Definition, FeedRegistry, Producer
from .events import FeedEvent, FeedEvents, producer_event
from .feeds import MCPFeed, ProjectionError
from .log import BrokerLog
from .runtime import Timer
from .storage import Store
from .webhooks import AllowedWebhooks

logger = logging.getLogger(__name__)


class Broker:
    def __init__(
        self, store: Store, registry: FeedRegistry, webhooks: AllowedWebhooks | None
    ):
        self.store = store
        self.registry = registry
        self.log = BrokerLog(store)
        self.webhooks = webhooks
        self.events = FeedEvents(log=self.log, webhooks=webhooks)
        self.timer = Timer(self._tick)
        self.sources_changed = asyncio.Event()

    def notify(self) -> None:
        """Wake each delivery mechanism only after events are committed."""
        self.log.notify()
        if self.webhooks:
            self.webhooks.wake()

    async def _tick(self, now: datetime, started_at: datetime) -> datetime | None:
        count, deadline = await asyncio.to_thread(self.store.tick, now)
        if count:
            self.notify()
        return deadline

    @asynccontextmanager
    async def lifespan(self, server: FastMCP) -> AsyncGenerator[dict, None]:
        installed = [
            Definition(
                name=name,
                type="installed",
                config={"source": key} if (key := catalog_id(source)) else {},
            )
            for name, source in self.registry.installed.items()
        ]
        with self.store.own_timer():
            await asyncio.to_thread(self.store.install, installed)
            self.sources_changed.set()
            async with self.timer.lifespan(server), asyncio.TaskGroup() as tasks:
                supervisor = tasks.create_task(self._supervise())
                try:
                    yield {}
                finally:
                    supervisor.cancel()

    async def _supervise(self) -> None:
        """Reconcile on configuration changes, outside any caller's auth context."""
        running: dict[str, tuple[Definition, asyncio.Task[None]]] = {}
        async with asyncio.TaskGroup() as tasks:
            while True:
                await self.sources_changed.wait()
                self.sources_changed.clear()
                try:
                    feeds = await asyncio.to_thread(self.store.list_feeds)
                except Exception:
                    logger.exception("Cannot read producer configuration. Retrying.")
                    await asyncio.sleep(1)
                    self.sources_changed.set()
                    continue
                desired = {
                    f.name: f
                    for f in feeds
                    if not f.paused and f.type not in {"clock", "topic", "aggregate"}
                }
                for name, (old, task) in list(running.items()):
                    if old != desired.get(name) or task.done():
                        task.cancel()
                        del running[name]
                for name, definition in desired.items():
                    if name in running:
                        continue
                    try:
                        source = self.registry.producer(definition)
                    except Exception as error:  # noqa: BLE001 - isolate operator code
                        logger.error(
                            "Cannot load feed %s (%s)", name, type(error).__name__
                        )
                        continue
                    if source is not None:
                        running[name] = (
                            definition,
                            tasks.create_task(self._run(definition, source)),
                        )

    async def _run(self, feed: Definition, source: Producer) -> None:
        delay = 1
        while True:
            try:
                cursor = await asyncio.to_thread(self.store.position, feed)
                if isinstance(source, MCPFeed):
                    await self._relay(feed, source, cursor)
                    return
                while True:
                    batch = await source._next_batch(cursor)
                    if batch is not None:
                        items = {
                            key: producer_event(feed, source, data)
                            for key, data in batch.events.items()
                        }
                        if not await self._save(feed, items, cursor, batch.cursor):
                            return
                        cursor = batch.cursor
                    delay = 1
                    await asyncio.sleep(source.every)
            except Exception as error:  # noqa: BLE001 - retry independent sources
                # Producer failures can include private upstream content.
                reason = (
                    str(error)
                    if isinstance(error, ProjectionError)
                    else type(error).__name__
                )
                logger.warning(
                    "Feed %s failed (%s). Retrying in %ds.", feed.name, reason, delay
                )
                await asyncio.sleep(delay)
                delay = min(60, delay * 2)

    async def _relay(
        self, feed: Definition, source: MCPFeed, cursor: str | None
    ) -> None:
        async with source.client() as upstream:
            subscription = subscribe_events(
                upstream,
                source.event,
                source.arguments,
                delivery="push",
                cursor=cursor,
            )
            async with aclosing(aiter(subscription)) as stream:
                async for event in stream:
                    item = source.project(event)
                    items = (
                        {event.event_id: FeedEvent.wrap(feed.name, item)}
                        if item
                        else {}
                    )
                    # The SDK advances the cursor on the last event of a batch.
                    # Save even an ignored event's confirmed progress.
                    if (
                        items or cursor != subscription.cursor
                    ) and not await self._save(
                        feed, items, cursor, subscription.cursor, forwarded=True
                    ):
                        return
                    cursor = subscription.cursor

    async def _save(
        self,
        feed: Definition,
        items: dict[str, FeedEvent],
        previous: str | None,
        position: str | None,
        *,
        forwarded: bool = False,
    ) -> bool:
        saved = await asyncio.to_thread(
            self.store.record,
            feed,
            items,
            previous=previous,
            position=position,
            forwarded=forwarded,
            now=datetime.now(UTC),
        )
        if saved and items:
            self.notify()
            self.timer.changed.set()
        return saved
