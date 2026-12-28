"""Pings reach whoever is listening, and are never saved."""

import asyncio
from datetime import UTC, datetime

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from fastmcp_events import (
    EventsClientExtension,
    new_webhook_secret,
    poll_events_mcp,
    subscribe_events,
    subscribe_webhook,
    verify_webhook,
)
from pydantic import BaseModel
from starlette.applications import Starlette
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from support import build_server, serve
from test_plugins import dsn, store  # noqa: F401

from croncierge import AllowedWebhooks, Clocks, Croncierge, Pings, Plugin


def connect(server):
    return Client(server, extensions=[EventsClientExtension()])


async def ping(client, name, text="CI is green", **more):
    result = await client.call_tool("send_ping", {"name": name, "text": text, **more})
    return result.structured_content


async def ping_until(client, name, listening):
    """Return the first ping sent once this many are listening."""
    async with asyncio.timeout(10):
        while (sent := await ping(client, name))["listening"] != listening:
            await asyncio.sleep(0.02)
        return sent


async def test_a_ping_reaches_every_stream_that_lists_its_name(store):  # noqa: F811
    server = Croncierge(store=store(), plugins=[Pings(), Clocks()], scheduler="local")
    received = {"fixer": [], "either": [], "other": [], "every": []}

    async def listen(who, arguments):
        async for event in subscribe_events(client, "pings", arguments):
            received[who].append(event)

    async with connect(server) as client, connect(server) as sender:
        assert (await ping(sender, "fixer"))["listening"] == 0
        async with asyncio.TaskGroup() as group:
            tasks = [
                group.create_task(listen("fixer", {"pings": ["fixer"]})),
                group.create_task(listen("either", {"pings": ["fixer", "docs"]})),
                group.create_task(listen("other", {"pings": ["docs"]})),
                group.create_task(listen("every", {"all": True})),
            ]
            sent = await ping_until(sender, "fixer", 3)
            assert (await ping(sender, "docs"))["listening"] == 3
            await ping(sender, "fixer", "Look at PR 12", data={"pr": 12})

            def texts(who):
                return [event.data["payload"]["text"] for event in received[who]]

            async with asyncio.timeout(10):
                while not all(
                    "Look at PR 12" in texts(who)
                    for who in ("fixer", "either", "every")
                ):
                    await asyncio.sleep(0.02)
            for task in tasks:
                task.cancel()
        assert {event.data["name"] for event in received["other"]} <= {"docs"}
        assert sent["event_id"] in {event.event_id for event in received["every"]}
        assert received["fixer"][-1].data == {
            "name": "fixer",
            "type": "ping.sent",
            "payload": {"text": "Look at PR 12", "data": {"pr": 12}},
        }
        await ping_until(sender, "fixer", 0)


async def test_a_client_that_polls_gets_pings_but_is_not_counted(tmp_path):
    server = build_server(tmp_path / "pings.db", scheduler="local")
    async with connect(server) as client:
        wanted = {"pings": ["fixer"]}
        start = await poll_events_mcp(client, "pings", wanted)
        sent = await ping(client, "fixer")
        assert sent["listening"] == 0
        found = await poll_events_mcp(client, "pings", wanted, cursor=start.cursor)
        assert [event.event_id for event in found.events] == [sent["event_id"]]


async def test_a_ping_is_not_saved(store):  # noqa: F811
    opened = store()
    server = Croncierge(store=opened, plugins=[Pings(), Clocks()], scheduler="local")
    async with connect(server) as client:
        await ping(client, "fixer")
        assert opened.list_feeds() == []
        assert opened.recent(now=datetime.now(UTC), limit=10) == []
        with pytest.raises(ToolError, match="Nothing in pings is saved"):
            await client.call_tool("list_events", {"plugin": "pings", "name": "fixer"})


async def test_a_plugin_saves_a_change_and_only_passes_its_event_on(store):  # noqa: F811
    class Note(BaseModel):
        text: str

    kept, live = Plugin("kept"), Plugin("live", retention=None)
    for plugin in (kept, live):
        plugin.event(f"{plugin.name}.note")(Note)
    opened = store()
    server = Croncierge(store=opened, plugins=[kept, live], scheduler="local")
    with pytest.raises(ValueError, match=r"Use tx\.emit"):
        await kept.send("a", Note(text="hi"))
    async with connect(server) as client:
        with pytest.raises(RuntimeError), live.transaction() as tx:
            tx.put("1", Note(text="lost"))
            tx.emit("a", Note(text="lost"))
            raise RuntimeError
        with live.transaction() as tx:
            tx.put("1", Note(text="hi"))
            sent = tx.emit("a", Note(text="hi"))
        where = {"plugin": "live", "name": "a"}
        found = (await client.call_tool("list_events", where)).data
        assert [event["event_id"] for event in found["events"]] == [sent.event_id]
        assert opened.recent(now=datetime.now(UTC), limit=10) == []
        with live.transaction(write=False) as tx:
            assert tx.names() == ["a"]
            assert tx.get(Note, "1") == Note(text="hi")


async def test_a_webhook_counts_as_listening(tmp_path):
    secret = new_webhook_secret()
    received = asyncio.Queue()

    async def receive(request):
        message = verify_webhook(secret, request.headers, await request.body())
        if message.get("type") == "verification":
            return JSONResponse({"challenge": message["challenge"]})
        await received.put(message)
        return Response(status_code=204)

    receiver = Starlette(routes=[Route("/receive", receive, methods=["POST"])])
    async with serve(receiver, tmp_path) as (origin, tls), asyncio.timeout(15):
        hooks = AllowedWebhooks(
            [origin], allow_private_addresses=True, ssl_context=tls, interval=0.1
        )
        auth = StaticTokenVerifier(tokens={"dev": {"client_id": "a", "sub": "a"}})
        server = Croncierge(
            tmp_path / "pings.db", plugins=[Pings()], auth=auth, webhooks=hooks
        )
        async with (
            serve(server.http_app()) as (url, _),
            Client(
                url + "/mcp", auth="dev", extensions=[EventsClientExtension()]
            ) as client,
        ):
            await subscribe_webhook(
                client,
                "pings",
                {"pings": ["fixer"]},
                url=origin + "/receive",
                secret=secret,
            )
            assert (await ping(client, "docs"))["listening"] == 0
            sent = await ping(client, "fixer")
            assert sent["listening"] == 1
            assert (await received.get())["eventId"] == sent["event_id"]


async def test_a_ping_needs_text(tmp_path):
    async with connect(build_server(tmp_path / "pings.db")) as client:
        with pytest.raises(ToolError):
            await ping(client, "fixer", " ")
