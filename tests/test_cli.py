"""Exercise CLI trust boundaries and live, authenticated HTTP connections."""

import asyncio
import sys
from contextlib import aclosing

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

from croncierge import Croncierge, Plugin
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
        assert list(events) == EVENT_NAMES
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
        [],
        ["--all", "--type", "message.published"],
        ["--all", "--kind", "release"],
        ["--agent", "Claude Code"],
        ["messages", "--url", "http://user:secret@127.0.0.1:8765/mcp"],
        ["messages", "--url", "http://example.invalid/mcp"],
    ],
)
def test_listen_rejects_unsafe_or_missing_selectors_before_connecting(
    monkeypatch, capsys, arguments
):
    async def unexpected_connection(*args, **kwargs):
        pytest.fail("Invalid arguments must be rejected before connecting")

    monkeypatch.setattr(Client, "__aenter__", unexpected_connection)
    monkeypatch.setattr(sys, "argv", ["croncierge", "listen", *arguments])
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 2
    assert "error" in capsys.readouterr().err.lower()


async def test_listen_waits_for_authenticated_stream_then_prints_one_matching_event(
    authenticated_endpoint,
):
    endpoint = authenticated_endpoint
    async with asyncio.timeout(15), Client(endpoint, auth="operator") as caller:
        for name in ("reviews", "builds", "ignored"):
            await caller.call_tool("create_channel", {"name": name})
        listener = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "croncierge.cli",
            "listen",
            "messages",
            "reviews",
            "builds",
            "--agent",
            "reviewer",
            "--url",
            endpoint,
            "--type",
            "message.published",
            "--once",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        assert listener.stderr is not None
        try:
            while line := await listener.stderr.readline():
                if line.startswith(b"Listening"):
                    break
            else:
                pytest.fail("Listener exited before its push stream was ready")
            await caller.call_tool(
                "post",
                {"from": "ci", "channel": "ignored", "message": "Should never print"},
            )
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
        finally:
            if listener.returncode is None:
                listener.terminate()
                await listener.wait()


@pytest.fixture
async def builds_endpoint(tmp_path):
    builds = Plugin("builds", follow="branches")

    class Broke(BaseModel):
        branch: str

    builds.event("build.broke")(Broke)

    @builds.tool
    def fail(branch: str) -> str:
        with builds.transaction() as tx:
            tx.emit(branch, Broke(branch=branch))
        return "Recorded."

    server = Croncierge(tmp_path / "builds.db", plugins=[builds])
    async with serve(server.http_app()) as (url, _):
        yield url + "/mcp"


async def _start_listening(endpoint, *arguments):
    return await asyncio.create_subprocess_exec(
        sys.executable,
        *("-m", "croncierge.cli", "listen", *arguments, "--url", endpoint),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )


async def test_listen_follows_names_in_a_custom_plugin(builds_endpoint):
    async with asyncio.timeout(15), Client(builds_endpoint) as caller:
        listener = await _start_listening(builds_endpoint, "builds", "main", "--once")
        try:
            assert listener.stderr is not None
            ready = await listener.stderr.readline()
            assert ready.startswith(b"Listening"), ready.decode()
            for branch in ("other", "main"):
                await caller.call_tool("fail", {"branch": branch})
            output, errors = await listener.communicate()
            assert listener.returncode == 0, errors.decode()
            assert EventOccurrence.model_validate_json(output).data["name"] == "main"
        finally:
            if listener.returncode is None:
                listener.terminate()
                await listener.wait()


async def test_listen_prints_why_the_server_refused(builds_endpoint):
    async with asyncio.timeout(15):
        listener = await _start_listening(builds_endpoint, "builds")
        _, errors = await listener.communicate()
    assert listener.returncode == 1
    assert "List branches by name" in errors.decode()
