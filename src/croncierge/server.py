"""Create one single-tenant MCP feed broker."""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

from fastmcp import FastMCP
from fastmcp.server.auth import AuthProvider

from ._scheduling import CREATE_HELP, EVENT, INSTRUCTIONS, install_tools
from .definitions import FeedRegistry, FeedType, Producer
from .sqlite import SQLiteStore
from .storage import Store
from .webhooks import AllowedWebhooks

# Older embedders install only the schedule tools on a separate server.
__all__ = ["CREATE_HELP", "EVENT", "INSTRUCTIONS", "create_server", "install_tools"]


def create_server(
    database: str | Path | None = None,
    *,
    store: Store | None = None,
    auth: AuthProvider | None = None,
    webhooks: AllowedWebhooks | None = None,
    feeds: Sequence[Producer] = (),
    feed_types: Sequence[FeedType[Any]] = (),
    catalog: bool = True,
) -> FastMCP:
    """Serve one shared broker. Authentication guards the whole server."""
    from .broker import Broker
    from .tools import INSTRUCTIONS as FEED_INSTRUCTIONS
    from .tools import install

    if webhooks is not None and auth is None:
        raise ValueError("Webhooks require an authenticated server.")
    if store is not None and database is not None:
        raise ValueError("Supply either database or store.")
    registry = FeedRegistry(feeds=feeds, feed_types=feed_types, catalog=catalog)
    if store is None:
        store = SQLiteStore(
            database if database is not None else "~/.croncierge/schedules.db"
        )
    broker = Broker(store, registry, webhooks)
    server = FastMCP(
        "Croncierge",
        instructions=FEED_INSTRUCTIONS,
        lifespan=broker.lifespan,
        auth=auth,
    )
    server.add_extension(broker.events)
    install(server, broker)
    return server
