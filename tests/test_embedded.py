"""Exercise the real control pipe and process group with a tiny guard stand-in."""

import asyncio
import contextlib
import os
import signal
import socket
from pathlib import Path

import pytest

from croncierge import _embedded
from croncierge._embedded import EmbeddedDagster

pytestmark = pytest.mark.skipif(os.name != "posix", reason="private Unix sockets")


@pytest.fixture
def broker(tmp_path, monkeypatch):
    guard = tmp_path / "guard.py"
    guard.write_text(
        """
import os, sys
from pathlib import Path

path = Path(os.environ["CRONCIERGE_DB"])
assert path.is_absolute() and os.getcwd() == "/"
assert os.environ["DAGSTER_HOME"] == str(path) + ".dagster"
assert os.getsid(0) == os.getpid()
assert "CRONCIERGE_TOKEN" not in os.environ
assert "CRONCIERGE_WEBHOOK_KEY" not in os.environ
assert "PYTHONPATH" not in os.environ
assert os.environ["CRONCIERGE_CHECKS"].startswith("/tmp/croncierge-")
assert sys.argv[1] == "example.defs"

def record(action):
    with path.open("a") as log:
        print(action, os.getpid(), file=log)

record("start")
if path.with_suffix(".blocked").exists():
    os.read(0, 1)
else:
    print("ready", flush=True)
    while os.read(0, 1):
        record("reload")
        print("ready", flush=True)
record("stop")
"""
    )
    monkeypatch.setattr(_embedded, "__file__", str(guard))
    monkeypatch.setenv("CRONCIERGE_TOKEN", "private")
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    monkeypatch.setenv("CRONCIERGE_WEBHOOK_KEY", "private")
    return EmbeddedDagster(tmp_path / "control.log", check, module="example.defs")


async def check(feed_id, revision):
    if feed_id == "slow":
        await asyncio.sleep(60)
    if feed_id == "bug":
        raise RuntimeError
    return None if revision == 1 else "HTTP 503"


async def wait_until(predicate):
    async with asyncio.timeout(5):
        while not predicate():
            await asyncio.sleep(0.01)


async def test_idle_burst_reload_stop_and_reactivate(broker):
    path = broker.database
    async with broker:
        broker.changed(False)
        await asyncio.sleep(0.05)
        assert broker.status == "idle" and not path.exists()
        broker.changed(True)
        await wait_until(lambda: broker.status == "ready")
        for _ in range(10):
            broker.changed(True)
        await wait_until(lambda: "reload" in path.read_text())
        broker.changed(False)
        await wait_until(lambda: broker.status == "idle")
        broker.changed(True)
        await wait_until(lambda: broker.status == "ready")
    assert broker.status == "idle"
    rows = [line.split() for line in path.read_text().splitlines()]
    assert [op for op, pid in rows] == ["start", "reload", "stop", "start", "stop"]
    assert rows[0][1] == rows[1][1] != rows[3][1]


async def test_runs_ask_the_server_for_their_checks(broker, caplog):
    async def ask(*request):
        path = broker._environment()["CRONCIERGE_CHECKS"]
        return await asyncio.to_thread(_embedded.ask, path, *request)

    async with broker:
        await wait_until(lambda: Path(broker._socket).exists())
        assert await asyncio.gather(ask("a", 1), ask("a", 2)) == [None, "HTTP 503"]
        assert await ask("bug", 1) == "no result from the server"
        assert "Cannot run a check." in caplog.text
        slow = asyncio.create_task(ask("slow", 1))
        await asyncio.sleep(0.1)
    # Closing the server ends a check that is still going.
    async with asyncio.timeout(5):
        assert await slow == "no result from the server"


async def test_guard_crash_restarts_without_another_change(broker, caplog):
    async with broker:
        broker.changed(True)
        await wait_until(lambda: broker.status == "ready")
        pid = int(broker.database.read_text().split()[1])
        os.kill(pid, signal.SIGKILL)
        await wait_until(lambda: broker.status == "retrying")
        await wait_until(lambda: broker.status == "ready")
    assert broker.database.read_text().count("start") == 2
    assert "Retrying" in caplog.text
    assert "private" not in caplog.text


async def test_stop_during_startup(broker):
    broker.database.with_suffix(".blocked").touch()
    async with asyncio.timeout(3), broker:
        broker.changed(True)
        await wait_until(broker.database.exists)
        assert broker.status == "starting"
    assert "stop" in broker.database.read_text()


async def test_dagster_keeps_running_for_its_ui(broker):
    guard = Path(_embedded.__file__)
    guard.write_text(guard.read_text() + '\nassert sys.argv[2] == "3000"\n')
    broker.ui = 3000
    async with broker:
        await wait_until(lambda: broker.status == "ready")
        broker.changed(False)
        await wait_until(lambda: "reload" in broker.database.read_text())
        await wait_until(lambda: broker.status == "ready")
    assert broker.status == "idle"


def test_ui_moves_to_a_free_port_when_3000_is_taken(monkeypatch):
    monkeypatch.setattr(_embedded, "find_spec", lambda name: object())
    with socket.socket() as other:
        other.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        with contextlib.suppress(OSError):  # Something else may be there already.
            other.bind(("127.0.0.1", 3000))
            other.listen()
        assert _embedded.ui_port() not in {None, 3000}
    monkeypatch.setattr(_embedded, "find_spec", lambda name: None)
    assert _embedded.ui_port() is None
