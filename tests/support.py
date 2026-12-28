"""Loopback servers and push subscriptions for protocol tests."""

import asyncio
import socket
import ssl
import time
from contextlib import aclosing, asynccontextmanager
from datetime import datetime
from typing import Any

import trustme
import uvicorn
from fastmcp_events import subscribe_events
from pydantic import BaseModel

from croncierge import (
    Channel,
    Clock,
    Clocks,
    CodeMonitors,
    Croncierge,
    DecisionMonitors,
    Messages,
)
from croncierge._ai import installed
from croncierge._builtin import default_plugins
from croncierge._producers import check, worker_source
from croncierge.definitions import CODE_MONITORS, MONITORS

# What a server advertises with every plugin on.
EVENT_NAMES = sorted({*default_plugins(), "code-monitors"} - {"activity"})


def due_polls(store, now=None):
    """The checks that an external Dagster would start at this time."""
    now = now or time.time()
    found = []
    for feed, every in store.registered_polls():
        if target := store.poll_target(feed.id, feed.revision, every):
            saved, cursor, checked, retry_after = target
            if now >= retry_after and (checked is None or checked + every <= now):
                found.append((saved, cursor))
    return found


async def run_due(store, build=worker_source):
    """Run every check that is due, as separate workers would."""
    due = due_polls(store)
    checks = [asyncio.to_thread(asyncio.run, check(store, *d, build)) for d in due]
    results = await asyncio.gather(*checks, return_exceptions=True)
    return len(due), results.count(True)


class Message(BaseModel):
    """An event for tests that only need one."""

    topic: str
    message: str
    context: dict[str, Any] = {}


def build_server(
    database=None,
    *,
    items=(),
    types=(),
    module=None,
    sites=None,
    off=(),
    monitors=True,
    also=(),
    **options,
):
    """A server that starts with these channels, clocks and monitors. It has every
    built-in plugin and type of code monitor except those in off, and any others in
    also, which can replace one. Without monitors, it has none of the plugins for them."""
    # Those that need no key.
    free = [name for name in CODE_MONITORS if name not in ("stock", "x")]
    own = {getattr(each, "name", each) for each in types}
    made = {
        "messages": lambda: Messages([i for i in items if isinstance(i, Channel)]),
        "clocks": lambda: Clocks([i for i in items if isinstance(i, Clock)]),
        "code-monitors": lambda: CodeMonitors(
            [i for i in items if not isinstance(i, (Channel, Clock))],
            types=[*(n for n in free if n not in own), *types],
            module=module,
            sites=sites,
        ),
    }
    # As in the default list, these need Dagster AI.
    if installed():
        made["decision-monitors"] = lambda: DecisionMonitors(sites=sites)
    if not monitors:
        off = {*off, *MONITORS}
    off = {*off, *(each.name for each in also)}
    builds = sorted((default_plugins() | made).items())
    plugins = [build() for name, build in builds if name not in off]
    return Croncierge(database, plugins=[*plugins, *also], **options)


def sent(store):
    """Take what clocks and monitors sent, in place of a running server."""
    return [item.event for item in store.take()]


def forget(store, event):
    """Remove one saved message, as deleting it does."""
    with store._transaction() as db:
        db.execute("DELETE FROM entries WHERE event_id=?", (event.event_id,))


def skip_ahead(monkeypatch, delay):
    """Move the clock that plugins use, so a slow test run can't reach a deadline
    early. Timers that are now due run at the next change."""

    class Later(datetime):
        @classmethod
        def now(cls, tz=None):
            return super().now(tz) + delay

    monkeypatch.setattr("croncierge.plugins.datetime", Later)


async def next_push(client, event, arguments, stack, tasks):
    """Open a stream and wait until its initial cursor is ready before publishing."""
    subscription = subscribe_events(client, event, arguments, delivery="push")
    stream = await stack.enter_async_context(aclosing(aiter(subscription)))
    incoming = tasks.create_task(anext(stream))
    while subscription.cursor is None:
        if incoming.done():
            raise AssertionError("Push stream completed without becoming ready")
        await asyncio.sleep(0.01)
    return incoming, subscription.cursor


@asynccontextmanager
async def serve(app, cert_dir=None):
    keyfile = certfile = None
    context = None
    scheme = "http"
    if cert_dir:
        ca = trustme.CA()
        cert = ca.issue_cert("127.0.0.1")
        cert.private_key_pem.write_to_path(cert_dir / "key.pem")
        cert.cert_chain_pems[0].write_to_path(cert_dir / "cert.pem")
        context = ssl.create_default_context()
        ca.configure_trust(context)
        scheme = "https"
        keyfile = str(cert_dir / "key.pem")
        certfile = str(cert_dir / "cert.pem")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        config = uvicorn.Config(
            app,
            log_level="error",
            access_log=False,
            ssl_keyfile=keyfile,
            ssl_certfile=certfile,
        )
        runner = uvicorn.Server(config)
        task = asyncio.create_task(runner.serve(sockets=[sock]))
        try:
            async with asyncio.timeout(10):
                while not runner.started:
                    if task.done():
                        await task
                        raise RuntimeError("Failed to start loopback test server")
                    await asyncio.sleep(0.01)
            yield f"{scheme}://127.0.0.1:{sock.getsockname()[1]}", context
        finally:
            runner.should_exit = True
            await task
