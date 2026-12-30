"""Run configured producers independently of connected MCP clients."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncGenerator
from contextlib import aclosing, asynccontextmanager, nullcontext
from copy import copy
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from fastmcp import FastMCP
from fastmcp_events import WebhookDelivery, subscribe_events
from pydantic import BaseModel

from . import _env
from ._deployment import DeploymentSync
from ._embedded import EmbeddedDagster
from ._location import DagsterDeployment
from ._polls import watch_polls
from ._producers import check
from ._registrations import Registration
from .definitions import (
    CODE_MONITORS,
    PUBLIC_TYPES,
    Definition,
    MonitorType,
    Producer,
    plugin_of,
)
from .events import Event, PluginEvents, event_schema, producer_event
from .log import BrokerLog
from .message_board import Messages
from .monitors import Check, MCPMonitor, Monitor, ProjectionError, failure
from .plugins import Plugin, run_timers
from .postgres import PostgresStore
from .runtime import Timer, commit
from .sqlite import SQLiteStore, SQLStore, _wrong_type
from .storage import StoredEvent

if TYPE_CHECKING:
    from .server import Croncierge

logger = logging.getLogger(__name__)


class Broker:
    def __init__(
        self,
        server: Croncierge,
        store: SQLStore,
        webhooks: WebhookDelivery | None,
        *,
        scheduler: str | DagsterDeployment,
    ):
        self.embedded = None
        self.deployment: DeploymentSync | None = None
        self._destination = None
        self.polls = None
        self.registrations: dict[str, Registration] = {}
        if scheduler not in ("local", "embedded", "dagster") and not isinstance(
            scheduler, DagsterDeployment
        ):
            raise ValueError("Choose embedded, dagster, or local scheduling.")
        if scheduler != "local":
            self.polls = store
        if scheduler == "embedded":
            if not isinstance(store, SQLiteStore):
                raise ValueError("Embedded Dagster requires SQLiteStore.")
            self.embedded = EmbeddedDagster(store.path, self._scheduled)
        elif isinstance(scheduler, DagsterDeployment):
            self._destination = scheduler
        self.server = server
        self.store = store
        self.address: str | None = None
        self.running = False
        self.stopped = False
        # What the plugins offer, by the type it's saved under.
        self.models: dict[str, type[BaseModel]] = {}
        self.custom: dict[str, MonitorType[Any]] = {}
        self.installed: dict[str, Producer] = {}
        self.plugins: dict[str, Plugin] = {}
        self._saved_types = store.plugin_types()
        self.loop: asyncio.AbstractEventLoop | None = None
        self.log = BrokerLog(store, self._catch_up)
        self.webhooks = webhooks
        self.events = PluginEvents(log=self.log, webhooks=webhooks)
        self.timer = Timer(self._tick)
        self.sources_changed = asyncio.Event()
        self.outgoing = asyncio.Event()
        self._delivering = asyncio.Lock()
        self.checks: dict[tuple[str, int], Check] = {}
        # The monitors that Dagster schedules, ready to run in this process.
        self.sources: dict[tuple[str, int], Monitor] = {}
        # A replacement factory can reject saved settings even if its Pydantic
        # model hasn't changed. Check before serving tools, outside write locks.
        self._unavailable: dict[str, tuple[dict[str, Any], str]] = {}

    def offer(self, plugin: Plugin) -> None:
        """Let agents create what is in a plugin."""
        _env.check(plugin.name, plugin.env)
        for each in plugin._types.values():
            _env.check(f"The {each.name} monitor", _env.names(each.env))
        for kind in plugin._models:
            if kind in self.models or kind in self.plugins:
                raise ValueError(f"Duplicate or reserved type: {kind}")
        self.models |= plugin._models
        self.custom |= plugin._types
        if not plugin._types:
            return
        for saved in self.store.list_feeds():
            if saved.type in plugin._types:
                try:
                    event_schema(saved, self.producer(saved))
                except Exception as error:  # noqa: BLE001 - isolate operator code
                    self._unavailable_source(saved, error)

    def _unavailable_source(self, feed: Definition, error: Exception) -> None:
        reason = failure(error)
        self._unavailable[feed.id] = feed.config, reason
        logger.error("Cannot load %s (%s)", feed.name, reason)

    def load_error(self, feed: Definition) -> str | None:
        """Why this server rejected the feed's current settings."""
        if feed.type == "ai":
            # In 0.1.0a1, this type asked a question about one page.
            return "This check is now a decision monitor. Delete it and use create_decision_monitor."
        if feed.type == "aggregate":
            return "Croncierge no longer combines monitors. Delete this one, and list each of them when you subscribe."
        config, reason = self._unavailable.get(feed.id, (None, None))
        if config == feed.config:
            return reason
        if name := self._off(feed):
            return (
                f"This type of monitor is off. Start the server with --enable {name}."
            )
        return None

    def _off(self, feed: Definition) -> str | None:
        """What to enable to run a saved code monitor, if its type is off."""
        if feed.type == "installed" or feed.kind in self.models:
            return None
        saved = "statuspage" if feed.kind == "incidents" else feed.kind
        return next((n for n, kind in CODE_MONITORS.items() if kind == saved), None)

    def producer(self, definition: Definition) -> Producer | None:
        """Resolve only trusted sources configured on this server."""
        if definition.type == "installed":
            return self.installed.get(definition.name)
        if definition.type in PUBLIC_TYPES:
            if self._off(definition):
                raise ValueError(self.load_error(definition))
            public = definition.public_source
            assert public is not None
            source, seconds = public
            return source.producer(name=definition.name, seconds=seconds)
        if definition.type in ("channel", "clock", *self.plugins):
            return None
        factory = self.custom.get(definition.type)
        if factory is None:
            raise ValueError(f"Unknown type {definition.type!r}.")
        settings = factory.config_model.model_validate(
            definition.config, extra="forbid"
        )
        source = factory.build(settings)
        if not (isinstance(source, (MCPMonitor, Monitor))):
            raise TypeError("A monitor type must build a Monitor or an MCPMonitor.")
        return source

    def available(self, feed: Definition) -> bool:
        if feed.type == "installed":
            return feed.name in self.installed
        if feed.type in self.plugins:
            return True
        return feed.kind in self.models and self.load_error(feed) is None

    def plugin_name(self, feed: Definition) -> str:
        """The plugin a feed belongs to, even if this server doesn't offer it."""
        if feed.type in (*self.plugins, "tasks"):
            return feed.type
        if feed.type in self._saved_types and feed.type not in self.models:
            return feed.type
        return plugin_of(feed.type)

    @property
    def runs_checks(self) -> bool:
        """Whether checks run in this process, with its environment variables. With a
        team's own Dagster, they run on its workers."""
        return self.embedded is not None or self.polls is None

    @property
    def board(self) -> Messages | None:
        board = self.plugins.get("messages")
        return board if isinstance(board, Messages) else None

    def publish(
        self,
        name: str,
        message: str,
        *,
        in_reply_to: str | None = None,
        expected_id: str | None = None,
        **options: Any,
    ) -> StoredEvent:
        """Store a message."""
        if expected_id is not None:
            feed = self.store.get(name, expected_id=expected_id)
            if feed.type != "channel":
                raise ValueError(_wrong_type(feed))
        if self.board is None:
            raise ValueError("The messages plugin is turned off.")
        return self.board.publish(name, message, in_reply_to=in_reply_to, **options)

    def owner(self, name: str, expected_id: str | None = None) -> Plugin | None:
        """The plugin that keeps data for a feed."""
        named = [f for f in self.store.list_feeds() if f.name == name]
        if not any(expected_id in (None, f.id) for f in named):
            return None
        feed = self.store.get(name, expected_id=expected_id)
        owner = self.plugins.get(self.plugin_name(feed))
        return owner if owner and owner._keeps_records else None

    def delete(self, name: str, *, expected_id: str | None = None) -> bool:
        if owner := self.owner(name, expected_id):
            return owner.delete(name)
        return self.store.delete(name, expected_id=expected_id)

    def notify(self) -> None:
        """Wake each delivery mechanism only after events are committed."""
        self.log.notify()
        if self.webhooks:
            self.webhooks.wake()

    def published(self) -> None:
        """A new arrival can also introduce the earliest expiry deadline."""
        self.notify()
        self.timer.changed.set()

    def committed(self) -> None:
        """A plugin saved something, from any thread."""
        if self.loop is not None:
            self.loop.call_soon_threadsafe(self._recorded)

    def _recorded(self) -> None:
        self.outgoing.set()
        self.published()

    async def _hand_over(self) -> None:
        """Give FastMCP the events that Croncierge keeps no copy of, in order. From then
        on, FastMCP alone decides how to hold them."""
        while True:
            await self.outgoing.wait()
            self.outgoing.clear()
            try:
                await self.deliver()
            except Exception:
                logger.exception("Cannot read new events. Retrying.")
                await asyncio.sleep(1)
                self.outgoing.set()

    async def _catch_up(self) -> None:
        """Deliver only if this process has saved something it hasn't passed on."""
        if self.outgoing.is_set() or self._delivering.locked():
            await self.deliver()

    async def deliver(self) -> None:
        """Pass on what is waiting. Call it before reading what FastMCP holds, so that
        a check that has finished also has its events there."""
        if not self.running:
            # Another process may be the one that serves this database.
            return
        async with self._delivering:
            for item in await asyncio.to_thread(self.store.take):
                if plugin := self.plugins.get(item.plugin):
                    try:
                        await plugin._give(item.event, forwarded=item.forwarded)
                    except Exception:
                        logger.exception("Cannot send event %s", item.event.event_id)

    def _polled(self) -> None:
        """A worker's batch can also be the last one from its feed."""
        self._recorded()
        self.sources_changed.set()

    async def _tick(self, now: datetime, started_at: datetime) -> datetime | None:
        count, deadline = await asyncio.to_thread(
            self.store.tick, now, clocks="clocks" in self.plugins
        )
        if count:
            self.outgoing.set()
            # A feed can have reached its end time.
            self.sources_changed.set()
        timer = await asyncio.to_thread(run_timers, self.store, self.plugins)
        return min((d for d in (deadline, timer) if d), default=None)

    def _say_what_is_off(self) -> None:
        off = {
            feed.name: name
            for feed in self.store.list_feeds()
            if not feed.paused and not feed.completed_at and (name := self._off(feed))
        }
        if off:
            logger.warning(
                "Not running these saved monitors: %s. Start the server with %s.",
                ", ".join(off),
                " ".join(f"--enable {name}" for name in sorted(set(off.values()))),
            )

    @asynccontextmanager
    async def lifespan(self, server: FastMCP) -> AsyncGenerator[dict, None]:
        with self.store.own_timer():
            if isinstance(self.store, SQLiteStore):
                self.store.announce(self.address)
            if self._destination:
                self.deployment = DeploymentSync(self._destination)
            # Revoke previous registrations before serving, even when restarting
            # in Dagster mode with fewer trusted declarations or without web monitors.
            self.store.schedule_polls([])
            await asyncio.to_thread(self.store.install, [])
            await asyncio.to_thread(self._say_what_is_off)
            self.sources_changed.set()
            # Workers can have recorded events while no server was running.
            self.outgoing.set()
            self.running, self.stopped = True, False
            self.loop = asyncio.get_running_loop()
            try:
                async with (
                    self.timer.lifespan(server),
                    self.embedded or nullcontext(),
                    asyncio.TaskGroup() as tasks,
                ):
                    supervisor = tasks.create_task(self._supervise())
                    courier = tasks.create_task(self._hand_over())
                    watcher = None
                    if isinstance(self.polls, SQLiteStore):
                        watcher = tasks.create_task(
                            watch_polls(self.polls, self._polled)
                        )
                    elif isinstance(self.polls, PostgresStore):
                        watcher = tasks.create_task(
                            self.polls.watch_polls(self._polled)
                        )
                    sync = (
                        tasks.create_task(self.deployment.run())
                        if self.deployment
                        else None
                    )
                    try:
                        yield {}
                    finally:
                        supervisor.cancel()
                        courier.cancel()
                        if watcher:
                            watcher.cancel()
                        if sync:
                            sync.cancel()
            finally:
                self.running, self.stopped = False, True
                self.loop = None
                self.checks.clear()
                self.sources.clear()
                self.registrations.clear()

    async def _supervise(self) -> None:
        """Reconcile on configuration changes, outside any caller's auth context."""
        running: dict[str, tuple[Definition, asyncio.Task[None] | Monitor]] = {}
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
                    f.id: f
                    for f in feeds
                    if not f.paused
                    and not f.completed_at
                    and f.type not in {"clock", "channel"}
                    and f.type not in self.plugins
                    and self.available(f)
                }
                for key, (old, task) in list(running.items()):
                    if old != desired.get(key) or (
                        isinstance(task, asyncio.Task) and task.done()
                    ):
                        if isinstance(task, asyncio.Task):
                            task.cancel()
                        self.checks.pop((old.id, old.revision), None)
                        self.sources.pop((old.id, old.revision), None)
                        del running[key]
                for key, definition in desired.items():
                    if key in running:
                        continue
                    try:
                        source = self.producer(definition)
                        if source is None:
                            continue
                        if definition.type != "installed":
                            # A factory can reuse a template. Each running instance
                            # must act on its own saved feed, including inside poll().
                            if getattr(source, "_owner", None) is not None:
                                source = copy(source)
                            source._bind(self.server, definition.name, definition.id)
                    except Exception as error:  # noqa: BLE001 - isolate operator code
                        self._unavailable_source(definition, error)
                        continue
                    if self.polls and isinstance(source, Monitor):
                        self.checks[definition.id, definition.revision] = Check()
                        self.sources[definition.id, definition.revision] = source
                        running[key] = (definition, source)
                    else:
                        running[key] = (
                            definition,
                            tasks.create_task(self._run(definition, source)),
                        )
                if self.polls:
                    try:
                        active = [
                            (f, s.every)
                            for f, s in running.values()
                            if isinstance(s, Monitor)
                        ]
                        desired_polls = {
                            f.id: Registration.of(f, every) for f, every in active
                        }
                        # A cancelled thread can otherwise commit stale permissions
                        # after a replacement broker has taken the process lock.
                        registration = asyncio.create_task(
                            asyncio.to_thread(self.polls.schedule_polls, active)
                        )
                        try:
                            await asyncio.shield(registration)
                        except asyncio.CancelledError:
                            await registration
                            raise
                        if self.embedded and desired_polls != self.registrations:
                            self.embedded.changed(bool(active))
                        if self.deployment:
                            self.deployment.changed(frozenset(desired_polls.values()))
                        self.registrations = desired_polls
                    except Exception:
                        logger.exception("Cannot register monitors. Retrying.")
                        await asyncio.sleep(1)
                        self.sources_changed.set()

    async def _scheduled(self, feed_id: str, revision: int) -> str | None:
        """Run a check that Dagster has started. Return why it failed, if it did."""
        source = self.sources.get((feed_id, revision))
        if source is None or self.polls is None:
            return None  # Changed or deleted while Dagster was starting the run.
        wanted = feed_id, revision, source.every
        target = await asyncio.to_thread(self.polls.poll_target, *wanted)
        if target is None:
            return None
        feed, cursor, *_ = target
        if await check(self.polls, feed, cursor, lambda _: source):
            return None
        if await asyncio.to_thread(self.polls.poll_target, *wanted) is None:
            return None
        status = await asyncio.to_thread(self.polls.poll_status, feed)
        error = status.error if status else None
        return error or "another check finished first"

    async def _run(self, feed: Definition, source: Producer) -> None:
        check = Check()
        if isinstance(source, Monitor):
            self.checks[feed.id, feed.revision] = check
        delay = 1
        while True:
            try:
                if isinstance(source, Monitor):
                    deadline = await asyncio.to_thread(
                        self.store.inherited_deadline, feed, source.every
                    )
                    if deadline > time.time():
                        saved = await asyncio.to_thread(self.store.poll_status, feed)
                        if saved:
                            check.status = saved.status
                            check.error = saved.error
                            check.last_success_at = saved.last_success_at
                        await asyncio.sleep(deadline - time.time())
                cursor = await asyncio.to_thread(self.store.position, feed)
                if isinstance(source, MCPMonitor):
                    await self._relay(feed, source, cursor)
                    return
                while True:
                    batch = await source._next_batch(cursor, check=check)
                    if batch is not None:
                        items = {
                            key: producer_event(feed, source, data)
                            for key, data in batch.events.items()
                        }
                        if not await self._save(
                            feed, items, cursor, batch.cursor, done=batch.done
                        ):
                            return
                        if batch.done:
                            self.sources_changed.set()
                            return
                        cursor = batch.cursor
                    check.last_success_at = datetime.now(UTC)
                    check.status = "ok"
                    check.error = None
                    delay = 1
                    await asyncio.sleep(source.every)
            except Exception as error:  # noqa: BLE001 - retry independent sources
                check.status = "retrying"
                # Producer failures can include private upstream content.
                reason = (
                    str(error) if isinstance(error, ProjectionError) else failure(error)
                )
                check.error = reason
                logger.warning(
                    "Monitor %s failed (%s). Retrying in %ds.", feed.name, reason, delay
                )
                await asyncio.sleep(delay)
                delay = min(60, delay * 2)

    async def _relay(
        self, feed: Definition, source: MCPMonitor, cursor: str | None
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
                        {event.event_id: Event.wrap(feed.name, item)} if item else {}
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
        items: dict[str, Event],
        previous: str | None,
        position: str | None,
        *,
        forwarded: bool = False,
        done: bool = False,
    ) -> bool:
        # Any batch can be the last one from a feed that stops after a count.
        recorded = self._polled if feed.stop_n else self._recorded
        return await commit(
            recorded if items else None,
            self.store.record,
            feed,
            items,
            previous=previous,
            position=position,
            forwarded=forwarded,
            done=done,
            now=datetime.now(UTC),
        )
