"""Exercise CLI trust boundaries and live, authenticated HTTP connections."""

import asyncio
import sys
from contextlib import aclosing, asynccontextmanager

import httpx
import pytest
from cryptography.fernet import Fernet
from fastmcp import Client
from fastmcp_events import (
    EventOccurrence,
    EventsClientExtension,
    list_events,
    new_webhook_secret,
    subscribe_events,
    subscribe_webhook,
)
from mcp.shared.exceptions import MCPError
from pydantic import BaseModel
from support import EVENT_NAMES, serve

from croncierge import Croncierge, Messages, Pings, Plugin, Tasks
from croncierge.cli import main


@pytest.fixture(autouse=True)
def isolated_cli(monkeypatch):
    monkeypatch.delenv("CRONCIERGE_TOKEN", raising=False)
    monkeypatch.delenv("CRONCIERGE_WEBHOOK_KEY", raising=False)


@pytest.mark.parametrize(
    ("args", "token", "message"),
    [
        (["--host", "0.0.0.0"], None, "CRONCIERGE_TOKEN"),
        (["--webhook-origin", "https://example.org"], None, "CRONCIERGE_TOKEN"),
        (["--webhook-origin", "https://example.org"], "test", "CRONCIERGE_WEBHOOK_KEY"),
        (["--stdio"], "test", "Use HTTP"),
        (["--stdio", "--webhook-origin", "https://example.org"], None, "Use HTTP"),
        (["--webhooks"], None, "CRONCIERGE_TOKEN"),
        (["--webhooks"], "test", "CRONCIERGE_WEBHOOK_KEY"),
    ],
)
def test_refuses_unsafe_transport_before_opening_storage(
    tmp_path, monkeypatch, capsys, args, token, message
):
    path = tmp_path / "agenda.db"
    if token:
        monkeypatch.setenv("CRONCIERGE_TOKEN", token)
    monkeypatch.setattr(sys, "argv", ["croncierge", "--db", str(path), *args])
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 2
    assert message in capsys.readouterr().err
    assert not path.exists()


@pytest.mark.parametrize(
    ("flags", "refusal"),
    [
        (["--webhook-origin", "https://example.org"], "not authorized"),
        # FastMCP looks up the address, then refuses to connect to a private one.
        (["--webhooks"], "could not be verified"),
    ],
)
async def test_cli_loads_webhook_settings_and_defaults_to_loopback(
    tmp_path, monkeypatch, flags, refusal
):
    path = tmp_path / "agenda.db"
    monkeypatch.setenv("CRONCIERGE_TOKEN", "operator")
    monkeypatch.setenv("CRONCIERGE_WEBHOOK_KEY", Fernet.generate_key().decode())
    monkeypatch.setattr(
        sys,
        "argv",
        ["croncierge", "--db", str(path), *flags],
    )
    launched = []

    def run(server, **options):
        launched.append((server, options))

    # Capture only the blocking process launcher. Serve the assembled app on a free port.
    monkeypatch.setattr("fastmcp.FastMCP.run", run)
    main()
    [(server, options)] = launched
    assert (options["host"], options["port"], options["transport"]) == (
        "127.0.0.1",
        8765,
        "http",
    )
    assert path.with_name("agenda.db.webhooks").is_dir()
    async with (
        serve(server.http_app()) as (url, _),
        Client(
            url + "/mcp", auth="operator", extensions=[EventsClientExtension()]
        ) as host,
    ):
        events = {event.name: event for event in await list_events(host)}
        assert list(events) == [n for n in EVENT_NAMES if n != "code-monitors"]
        assert set(events["messages"].delivery) == {"webhook", "push", "poll"}
        with pytest.raises(MCPError, match=refusal):
            await subscribe_webhook(
                host,
                "clocks",
                {"clocks": ["test"]},
                url="https://127.0.0.1/receive",
                secret=new_webhook_secret(),
            )


@pytest.fixture
async def authenticated_endpoint(tmp_path, monkeypatch):
    monkeypatch.setenv("CRONCIERGE_TOKEN", "operator")
    monkeypatch.setattr(
        sys, "argv", ["croncierge", "--db", str(tmp_path / "agenda.db")]
    )
    apps = []
    monkeypatch.setattr(
        "fastmcp.FastMCP.run", lambda server, **_: apps.append(server.http_app())
    )
    main()
    async with serve(apps[0]) as (url, _):
        yield url + "/mcp"


async def test_http_worker_receives_the_callers_data_after_disconnect(
    authenticated_endpoint,
):
    endpoint = authenticated_endpoint
    async with asyncio.timeout(15):
        async with httpx.AsyncClient(trust_env=False) as http:
            for headers in ({}, {"Authorization": "Bearer wrong"}):
                assert (
                    await http.post(endpoint, headers=headers, json={})
                ).status_code == 401
        async with Client(
            endpoint, auth="operator", extensions=[EventsClientExtension()]
        ) as worker:
            sub = subscribe_events(
                worker,
                "clocks",
                {"clocks": ["release"]},
                delivery="push",
            )
            async with aclosing(aiter(sub)) as stream, asyncio.TaskGroup() as tasks:
                incoming = tasks.create_task(anext(stream))
                while sub.cursor is None:
                    assert not incoming.done()
                    await asyncio.sleep(0.01)
                data = {
                    "note": "Check the release report.",
                    "context": {"build": 61, "regions": ["us", "eu"]},
                }
                async with Client(endpoint, auth="operator") as caller:
                    receipt = await caller.call_tool(
                        "create_clock",
                        {"name": "release", **data, "when": "in 2s"},
                    )
                assert not caller.is_connected()
                assert not incoming.done()
                event = await incoming
                assert event.name == "clocks"
                assert event.data == {
                    "name": "release",
                    "type": "clock.fired",
                    "payload": {
                        "clock": "release",
                        **data,
                        "scheduled_for": receipt.structured_content["next_at"],
                    },
                }
                completed = await worker.call_tool("get_clock", {"name": "release"})
                assert completed.structured_content["status"] == "completed"
                history = await worker.call_tool(
                    "list_events", {"plugin": "clocks", "name": "release"}
                )
                assert [
                    item["event_id"] for item in history.structured_content["events"]
                ] == [event.event_id]


@pytest.mark.parametrize(
    "arguments",
    [
        ["messages"],
        ["--url", "http://user:secret@127.0.0.1:8765/mcp"],
        ["--url", "http://example.invalid/mcp"],
    ],
)
def test_listen_rejects_bad_arguments_before_connecting(monkeypatch, capsys, arguments):
    async def unexpected_connection(*args, **kwargs):
        pytest.fail("Invalid arguments must be rejected before connecting")

    monkeypatch.setattr(Client, "__aenter__", unexpected_connection)
    monkeypatch.setattr(sys, "argv", ["croncierge", "listen", *arguments])
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 2
    assert "error" in capsys.readouterr().err.lower()


@asynccontextmanager
async def listening(endpoint, *arguments):
    """Run croncierge listen, and wait until its subscriptions are active."""
    listener = await asyncio.create_subprocess_exec(
        sys.executable,
        *("-m", "croncierge.cli", "listen", *arguments, "--url", endpoint),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    assert listener.stderr is not None
    said = b""
    try:
        while line := await listener.stderr.readline():
            said += line
            if line.startswith(b"Listening"):
                break
        else:
            pytest.fail(f"Listener exited before it was ready: {said.decode()}")
        yield listener, said.decode()
    finally:
        if listener.returncode is None:
            listener.terminate()
            await listener.wait()


async def test_listen_prints_one_event_of_the_chosen_type(authenticated_endpoint):
    endpoint = authenticated_endpoint
    async with (
        asyncio.timeout(15),
        Client(endpoint, auth="operator") as caller,
        listening(endpoint, "--type", "message.published", "--once") as (listener, _),
    ):
        await caller.call_tool("send_ping", {"name": "ci", "text": "Not this one"})
        expected = await caller.call_tool(
            "post",
            {
                "from": "ci",
                "channel": "builds",
                "message": "Ready",
                "context": {"branch": "main"},
            },
        )
        output, errors = await listener.communicate()
        assert listener.returncode == 0, errors.decode()
        event = EventOccurrence.model_validate_json(output)
        receipt = expected.structured_content
        assert receipt is not None
        assert event.name == "messages"
        assert event.event_id == receipt["event_id"]
        assert event.data == receipt["data"]


async def test_listen_prints_events_from_every_plugin(tmp_path):
    builds = Plugin("builds", follow="branches")

    class Broke(BaseModel):
        branch: str

    builds.event("build.broke")(Broke)

    @builds.filter
    def matching(event, prefix: str | None = None) -> bool | None:
        return None if prefix is None or event.name.startswith(prefix) else False

    @builds.tool
    def fail(branch: str) -> str:
        with builds.transaction() as tx:
            tx.emit(branch, Broke(branch=branch))
        return "Recorded."

    picky = Plugin("picky")
    picky.event("picky.event")(type("Picky", (BaseModel,), {}))

    @picky.filter
    def only(event, secret: str) -> bool | None:
        return None

    server = Croncierge(
        tmp_path / "all.db", plugins=[Messages(), Tasks(), Pings(), builds, picky]
    )
    calls = [
        ("post", {"from": "a", "to": ["b"], "channel": "reviews", "message": "Hi"}),
        ("create_task", {"from": "a", "assignee": "b", "board": "t", "title": "Fix"}),
        ("send_ping", {"name": "b", "text": "Done"}),
        ("fail", {"branch": "main"}),
    ]
    async with asyncio.timeout(15), serve(server.http_app()) as (url, _):
        endpoint = url + "/mcp"
        async with (
            Client(endpoint) as caller,
            listening(endpoint) as (listener, said),
        ):
            assert "Skipping picky" in said
            for tool, arguments in calls:
                await caller.call_tool(tool, arguments)
            found = [
                EventOccurrence.model_validate_json(await listener.stdout.readline())
                for _ in calls
            ]
    assert {(event.name, event.data["type"]) for event in found} == {
        ("messages", "message.published"),
        ("tasks", "task.available"),
        ("pings", "ping.sent"),
        ("builds", "build.broke"),
    }
