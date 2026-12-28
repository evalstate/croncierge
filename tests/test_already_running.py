"""Start servers that compete for a database or a port."""

import socket
import subprocess
import sys
import time
from contextlib import contextmanager

import pytest


@pytest.fixture
def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture
def command(tmp_path, monkeypatch):
    monkeypatch.delenv("CRONCIERGE_TOKEN", raising=False)

    def build(port, db="agenda.db", *flags):
        path = str(tmp_path / db)
        args = ["--db", path, "--port", str(port), *flags]
        return [sys.executable, "-m", "croncierge.cli", *args]

    return build


def start(command):
    return subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)


def wait_until_ready(server, port):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        assert server.poll() is None, server.stdout.read().decode()
        try:
            socket.create_connection(("127.0.0.1", port), 1).close()
            return
        except OSError:
            time.sleep(0.05)
    pytest.fail("The server did not start")


@contextmanager
def running(command, port):
    server = start(command)
    try:
        wait_until_ready(server, port)
        yield server
    finally:
        server.kill()
        server.communicate()


def refusal(command):
    result = subprocess.run(
        command, check=False, capture_output=True, text=True, timeout=30
    )
    assert result.returncode == 1
    assert "Traceback" not in result.stderr
    return result.stderr


def test_second_server_gives_the_running_address(command, port):
    with running(command(port), port):
        address = f"already running at http://127.0.0.1:{port}/mcp\n"
        assert address in refusal(command(port))
        # The address belongs to the running server, whatever port was asked for.
        assert address in refusal(command(port + 1 if port < 65535 else port - 1))
        assert address in refusal(
            command(port, "agenda.db", "--monitor", "pypi/fastmcp")
        )


def test_busy_port_with_a_different_database_suggests_another_port(command, port):
    with running(command(port), port):
        message = refusal(command(port, "other.db"))
    assert f"Port {port} is already in use" in message
    assert "--port" in message
    assert "already running at" not in message


def test_simultaneous_starts_leave_one_server(command, port):
    servers = [start(command(port)), start(command(port))]
    try:
        deadline = time.monotonic() + 30
        while all(s.poll() is None for s in servers) and time.monotonic() < deadline:
            time.sleep(0.05)
        [loser] = [s for s in servers if s.poll() is not None]
        [winner] = [s for s in servers if s is not loser]
        output = loser.stdout.read().decode()
        assert loser.returncode == 1
        assert "already running" in output
        assert "Traceback" not in output
        wait_until_ready(winner, port)
    finally:
        for server in servers:
            server.kill()
            server.wait()
            server.stdout.close()


def test_server_starts_again_after_a_crash(command, port):
    with running(command(port), port) as server:
        server.kill()
        server.wait()
        with running(command(port), port):
            assert f"127.0.0.1:{port}/mcp" in refusal(command(port))


def test_many_processes_can_create_one_database(tmp_path):
    code = "import sys; from croncierge.sqlite import SQLiteStore; SQLiteStore(sys.argv[1])"
    for number in range(3):
        path = str(tmp_path / f"{number}.db")
        opened = [subprocess.Popen([sys.executable, "-c", code, path]) for _ in "abcd"]
        assert [process.wait(30) for process in opened] == [0] * 4
