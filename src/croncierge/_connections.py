"""Who is connected and what this process sent them. Kept in memory for show_activity."""

from __future__ import annotations

import time
from collections import OrderedDict
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from typing import Any, Literal
from urllib.parse import urlsplit

from fastmcp.server.middleware import Middleware
from pydantic import AwareDatetime, BaseModel, Field

RECEIPTS = 2000
CLIENTS = 200
# A client that polls has no connection to watch, so it leaves after a pause.
POLLS_FOR = timedelta(minutes=5)
CLIENTS_FOR = timedelta(hours=1)


class Subscription(BaseModel):
    """A client that receives events, over a stream, by polling, or on a webhook."""

    id: str
    delivery: Literal["stream", "poll", "webhook"]
    client: str | None = Field(description="Name and version, as the client gave them.")
    agent: str | None = Field(description="The agent it subscribed as.")
    event: str
    arguments: dict[str, Any]
    since: AwareDatetime | None
    last_seen: AwareDatetime | None
    sent: int | None = Field(description="Events sent since it subscribed.")
    error: str | None = None


class SeenClient(BaseModel):
    """A client that called a tool in the last hour."""

    client: str
    calls: int
    last_tool: str
    last_seen: AwareDatetime


class Receipt(BaseModel):
    subscription: str
    agent: str | None
    client: str | None
    delivery: str
    at: AwareDatetime


_current: ContextVar[Subscription | None] = ContextVar("subscription", default=None)


def client_name(session: Any) -> str | None:
    params = getattr(session, "client_params", None)
    info = getattr(params, "client_info", None)
    return f"{info.name} {info.version}".strip()[:200] if info else None


class Connections(Middleware):
    def __init__(self) -> None:
        self.streams: dict[int, Subscription] = {}
        self.polls: dict[tuple, Subscription] = {}
        self.clients: OrderedDict[str, SeenClient] = OrderedDict()
        self.receipts: OrderedDict[str, list[Receipt]] = OrderedDict()
        self._next = 0

    def _new(self, delivery: Literal["stream", "poll"], session: Any, params: Any):
        self._next += 1
        arguments = params.arguments or {}
        agent = arguments.get("agent")
        now = datetime.now(UTC)
        return Subscription(
            id=f"{delivery}-{self._next}",
            delivery=delivery,
            client=client_name(session),
            agent=agent if isinstance(agent, str) else None,
            event=params.name,
            arguments=arguments,
            since=now,
            last_seen=now,
            sent=0,
        )

    def open(self, session: Any, params: Any) -> Subscription:
        stream = self._new("stream", session, params)
        self.streams[self._next] = stream
        _current.set(stream)
        return stream

    def close(self, stream: Subscription) -> None:
        self.streams = {k: s for k, s in self.streams.items() if s is not stream}
        _current.set(None)

    def polled(self, session: Any, params: Any) -> None:
        key = (client_name(session), params.name, repr(params.arguments))
        found = self.polls.pop(key, None) or self._new("poll", session, params)
        found.last_seen = datetime.now(UTC)
        self.polls[key] = found
        _current.set(found)
        self._forget()

    def sent(self, event_id: str) -> None:
        """Note an event that is about to go to the subscription being served."""
        if (to := _current.get()) is None:
            return
        now = datetime.now(UTC)
        to.sent, to.last_seen = (to.sent or 0) + 1, now
        receipts = self.receipts.setdefault(event_id, [])
        if all(receipt.subscription != to.id for receipt in receipts):
            receipts.append(
                Receipt(
                    subscription=to.id,
                    agent=to.agent,
                    client=to.client,
                    delivery=to.delivery,
                    at=now,
                )
            )
        while len(self.receipts) > RECEIPTS:
            self.receipts.popitem(last=False)

    async def on_call_tool(self, context, call_next):
        # The app calls this one again and again, so it would hide everything else.
        if context.message.name != "show_activity" and context.fastmcp_context:
            name = client_name(context.fastmcp_context.session) or "Unknown client"
            found = self.clients.pop(name, None)
            self.clients[name] = SeenClient(
                client=name,
                calls=found.calls + 1 if found else 1,
                last_tool=context.message.name,
                last_seen=datetime.now(UTC),
            )
            while len(self.clients) > CLIENTS:
                self.clients.popitem(last=False)
        return await call_next(context)

    def _forget(self) -> None:
        cutoff = datetime.now(UTC) - POLLS_FOR
        self.polls = {
            k: s for k, s in self.polls.items() if s.last_seen and s.last_seen > cutoff
        }

    def list_clients(self) -> list[SeenClient]:
        cutoff = datetime.now(UTC) - CLIENTS_FOR
        return [c for c in reversed(self.clients.values()) if c.last_seen > cutoff]

    async def subscriptions(self, webhooks: Any, names: set[str]) -> list[Subscription]:
        self._forget()
        found = [*self.streams.values(), *self.polls.values()]
        if webhooks is not None:
            for name in sorted(names):
                found += await _webhooks(webhooks, name)
        return found


async def _webhooks(webhooks: Any, name: str) -> list[Subscription]:
    # FastMCP 4.2.11 has no public way to list these.
    from fastmcp_events.webhook_delivery import _Progress
    from fastmcp_events.webhook_delivery import _Subscription as Lease

    found = []
    for key in await webhooks._index(f"index-{name}"):
        lease = await webhooks._load(Lease, f"sub-{key}")
        if lease is None or lease.refresh_before.timestamp() < time.time():
            continue
        progress = await webhooks._load(_Progress, f"progress-{key}")
        agent = lease.arguments.get("agent")
        found.append(
            Subscription(
                id=f"webhook-{key}",
                delivery="webhook",
                # The rest of the URL can hold a secret.
                client=urlsplit(lease.url).hostname,
                agent=agent if isinstance(agent, str) else None,
                event=lease.name,
                arguments=lease.arguments,
                since=None,
                last_seen=progress.last_delivery_at if progress else None,
                sent=None,
                error=progress.last_error if progress else None,
            )
        )
    return found
