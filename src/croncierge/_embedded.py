"""One private Dagster instance per active SQLite broker (POSIX).

The guard runs this file in its own session with the broker's interpreter.
Its stdin is a lifeline: even SIGKILL of the broker closes the pipe. All
Dagster processes, including reloaded locations and run workers, inherit
the guard's process group, never the broker's MCP streams.

Dagster decides when a check is due and records how it went. The check itself
happens in the broker, which already has every monitor, setting, and API key. A
run asks for it over a private Unix socket and waits for the result.

Verified with Dagster 1.13.35. The private gRPC imports below are the same APIs
Dagster uses to reload a code-server proxy and validate a code location.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Awaitable, Callable
from contextlib import suppress
from importlib.util import find_spec
from pathlib import Path
from typing import TYPE_CHECKING, Self

if TYPE_CHECKING:
    from dagster import DagsterInstance

logger = logging.getLogger(__name__)

SETTINGS = "telemetry:\n  enabled: false\nnux:\n  enabled: false\n"
# Written by earlier versions. The guard refuses any other file, which isn't its own.
OLD_SETTINGS = "telemetry:\n  enabled: false\n"


# Where a run asks the broker for its check.
CHECKS = "CRONCIERGE_CHECKS"


def ask(path: str, feed_id: str, revision: int) -> str | None:
    """Have the broker run one check. Return why it failed, if it did."""
    with socket.socket(socket.AF_UNIX) as client:
        client.connect(path)
        client.sendall(json.dumps([feed_id, revision]).encode() + b"\n")
        with client.makefile("rb") as replies:
            reply = replies.readline()
    # The server stopped, or its own code failed. Its log has the reason.
    return json.loads(reply) if reply else "no result from the server"


def ui_port() -> int | None:
    """Where to serve Dagster's UI, if dagster-webserver is installed."""
    if os.name != "posix" or find_spec("dagster_webserver") is None:
        return None
    with socket.socket() as probe:
        # Dagster's own default. Connecting also finds a server on every address,
        # which some systems let another program bind over.
        if probe.connect_ex(("127.0.0.1", 3000)):
            return 3000
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class EmbeddedDagster:
    def __init__(
        self,
        database: Path,
        check: Callable[[str, int], Awaitable[str | None]],
        *,
        module: str = "croncierge.dagster",
    ):
        self.database = database.expanduser().resolve()
        self.module = module
        self._check = check
        self._socket = ""
        self._answers: set[asyncio.Task[None]] = set()
        # With a port for the UI, Dagster runs even while there is nothing to check.
        self.ui: int | None = None
        self.status = "idle"
        self._active = False
        self._closed = False
        self._change = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._proc: asyncio.subprocess.Process | None = None

    async def __aenter__(self) -> Self:
        if self._task is not None:
            raise RuntimeError("Embedded Dagster is already running.")
        self._closed = False
        self._change = asyncio.Event()
        if self.ui:
            self.changed(True)
        self._task = asyncio.create_task(self._serve())
        return self

    async def __aexit__(self, *exc: object) -> None:
        self._closed = True
        self.changed(False)
        assert self._task is not None
        await asyncio.shield(self._task)
        self._task = None

    def changed(self, active: bool) -> None:
        """Signal a committed configuration change on the broker event loop."""
        active = active or (self.ui is not None and not self._closed)
        if active and os.name != "posix":
            raise RuntimeError(
                "Embedded Dagster requires private Unix sockets. "
                "Use an external Dagster instance on this platform."
            )
        if active and self.status in {"idle", "ready"}:
            self.status = "starting"
        if not active and self._proc and self._proc.stdin:
            self._proc.stdin.close()  # interrupt an in-flight startup or reload
        self._active = active
        self._change.set()

    def _environment(self) -> dict[str, str]:
        keys = ("HOME", "PATH", "LANG", "LC_ALL", "SSL_CERT_FILE", "SSL_CERT_DIR")
        env = {key: os.environ[key] for key in keys if key in os.environ}
        env["CRONCIERGE_DB"] = str(self.database)
        env["DAGSTER_HOME"] = f"{self.database}.dagster"
        env[CHECKS] = self._socket
        return env

    async def _serve(self) -> None:
        if os.name != "posix":
            return await self._supervise()
        # A Unix socket's path has to be short, so it can't be beside the database.
        with tempfile.TemporaryDirectory(prefix="croncierge-", dir="/tmp") as private:
            self._socket = str(Path(private) / "checks.sock")
            server = await asyncio.start_unix_server(self._answer, self._socket)
            try:
                await self._supervise()
            finally:
                server.close()
                for answer in self._answers:
                    answer.cancel()

    async def _answer(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Run the check that a Dagster run asks for. Stop if that run is stopped."""
        task = asyncio.current_task()
        assert task is not None
        self._answers.add(task)
        try:
            request = await reader.readline()
            if not request:
                return
            work = asyncio.ensure_future(self._check(*json.loads(request)))
            gone = asyncio.create_task(reader.read())
            try:
                await asyncio.wait({work, gone}, return_when=asyncio.FIRST_COMPLETED)
                if work.done():
                    writer.write(json.dumps(work.result()).encode() + b"\n")
                    await writer.drain()
            finally:
                work.cancel()
                gone.cancel()
        except ConnectionError:
            pass
        except Exception:
            logger.exception("Cannot run a check.")
        finally:
            self._answers.discard(task)
            writer.close()

    async def _supervise(self) -> None:
        delay = 1
        while not self._closed:
            if not self._active:
                self.status = "idle"
                self._change.clear()
                await self._change.wait()
                delay = 1
                continue
            self.status = "starting"
            self._change.clear()
            try:
                await self._session()
            except (OSError, ValueError) as error:
                if self._active:
                    self.status = "retrying"
                    logger.warning(
                        "Embedded Dagster unavailable (%s). Retrying in %ds.",
                        type(error).__name__,
                        delay,
                    )
                    self._change.clear()
                    with suppress(TimeoutError):
                        await asyncio.wait_for(self._change.wait(), delay)
                    delay = min(30, delay * 2)
        self.status = "idle"

    async def _session(self) -> None:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-P",
            str(Path(__file__).resolve()),
            self.module,
            *([str(self.ui)] if self.ui else []),
            cwd="/",
            env=self._environment(),
            start_new_session=True,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        )
        assert proc.stdin and proc.stdout
        self._proc = proc
        exited = asyncio.create_task(proc.wait())
        exited.add_done_callback(lambda _: self._change.set())
        try:
            while self._active:
                # A change during startup is applied after the first acknowledgment.
                self.status = "starting"
                reply = await asyncio.wait_for(proc.stdout.readline(), 60)
                if reply != b"ready\n":
                    # Never surface arbitrary text from the subprocess.
                    if reply.strip() in {
                        b"locked",
                        b"configuration",
                        b"code",
                        b"daemon",
                    }:
                        logger.warning(
                            "Embedded Dagster failure (%s).", reply.decode().strip()
                        )
                    raise ChildProcessError
                if not self._change.is_set():
                    self.status = "ready"
                await self._change.wait()
                if not self._active:
                    break
                await asyncio.sleep(0.1)  # coalesce a burst of definition changes
                if proc.returncode is not None:
                    raise ChildProcessError
                if self._active:
                    self._change.clear()
                    proc.stdin.write(b"r")
                    await proc.stdin.drain()
        finally:
            self._proc = None
            proc.stdin.close()
            with suppress(TimeoutError):
                await asyncio.wait_for(asyncio.shield(exited), 7)
            # Also sweep descendants left by an abruptly killed guard.
            with suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGKILL)
            await exited


def _control(reload: threading.Event) -> None:
    while os.read(0, 4096):
        reload.set()
    # Interrupt even during a slow import or a wedged gRPC call.
    os.kill(os.getpid(), signal.SIGINT)
    time.sleep(6)
    os.killpg(os.getpid(), signal.SIGKILL)


def _recover_runs(instance: DagsterInstance) -> None:
    """Only the holder of the private instance lock may retire orphaned runs."""
    from dagster import DagsterRunStatus, RunsFilter

    active = [
        DagsterRunStatus.STARTING,
        DagsterRunStatus.STARTED,
        DagsterRunStatus.CANCELING,
    ]
    for run in instance.get_runs(filters=RunsFilter(statuses=active)):
        if "croncierge/id" in run.tags:
            instance.report_run_failed(run, "The embedded worker was interrupted.")


def _run(
    work: Path, children: list[subprocess.Popen[bytes]], reload: threading.Event
) -> None:
    from dagster import DagsterInstance
    from dagster._api.list_repositories import sync_list_repositories_grpc
    from dagster._grpc.client import DagsterGrpcClient

    def spawn(*args: str) -> None:
        children.append(
            subprocess.Popen(
                [sys.executable, "-m", *args],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        )

    def check_children() -> None:
        if any(child.poll() is not None for child in children):
            raise ChildProcessError

    socket = str(work / "code.sock")
    workspace = work / "workspace.yaml"
    workspace.write_text(
        f"load_from:\n  - grpc_server:\n      socket: {socket}\n"
        "      location_name: croncierge\n"
    )
    spawn("dagster", "code-server", "start", "-m", sys.argv[1], "--socket", socket)
    client = DagsterGrpcClient(socket=socket)
    while not Path(socket).exists():
        check_children()
        time.sleep(0.1)
    sync_list_repositories_grpc(client)
    with DagsterInstance.get() as instance:
        _recover_runs(instance)
        started = time.time()
        spawn("dagster._daemon", "run", "-w", str(workspace))
        while True:
            check_children()
            beats = instance.get_daemon_heartbeats()
            if all(
                k in beats and beats[k].timestamp >= started
                for k in ("SCHEDULER", "SENSOR")
            ):
                break
            time.sleep(0.25)
        if len(sys.argv) > 2:
            # Read-only, because Croncierge starts and stops the schedules. The checks
            # go on if the UI stops, so it isn't one of the children.
            subprocess.Popen(
                [
                    *(sys.executable, "-m", "dagster_webserver", "--read-only"),
                    *("-h", "127.0.0.1", "-p", sys.argv[2], "-w", str(workspace)),
                ],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        print("ready", flush=True)
        while True:
            if reload.wait(2):
                reload.clear()
                client.reload_code(timeout=30)
                # ReloadCode can return success even when importing failed.
                sync_list_repositories_grpc(client)
                print("ready", flush=True)
            check_children()
            client.get_server_id(timeout=5)
            beats = instance.get_daemon_heartbeats()
            if any(
                time.time() - beats[k].timestamp > 120 for k in ("SCHEDULER", "SENSOR")
            ):
                raise TimeoutError


def _guard() -> None:
    import fcntl

    signal.signal(signal.SIGINT, signal.default_int_handler)
    reload = threading.Event()
    threading.Thread(target=_control, args=(reload,), daemon=True).start()
    os.umask(0o077)
    home = Path(os.environ["DAGSTER_HOME"])
    home.mkdir(mode=0o700, exist_ok=True)
    if home.is_symlink() or home.stat().st_uid != os.getuid():
        raise PermissionError
    home.chmod(0o700)
    with (
        (home / "embedded.lock").open("a") as lock,
        tempfile.TemporaryDirectory(prefix="croncierge-", dir="/tmp") as directory,
    ):
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("locked", flush=True)
            return
        config = home / "dagster.yaml"
        if not config.is_symlink() and (
            not config.exists() or config.read_text() == OLD_SETTINGS
        ):
            config.write_text(SETTINGS)
        if config.is_symlink() or config.read_text() != SETTINGS:
            print("configuration", flush=True)
            return
        # Includes Dagster's *inner* gRPC socket, created via tempfile.
        os.environ["TMPDIR"] = directory
        os.chdir(directory)
        children: list[subprocess.Popen[bytes]] = []
        try:
            _run(Path(directory), children, reload)
        except Exception:  # noqa: BLE001 - never forward raw Dagster errors
            print("code" if len(children) < 2 else "daemon", flush=True)
        finally:
            signal.signal(signal.SIGINT, signal.SIG_IGN)
            os.killpg(os.getpid(), signal.SIGINT)
            for child in children:
                with suppress(subprocess.TimeoutExpired):
                    child.wait(timeout=2)


if __name__ == "__main__":
    if len(sys.argv) not in (2, 3) or os.getsid(0) != os.getpid():
        sys.exit("Expected the private embedded Dagster supervisor.")
    try:
        _guard()
    except KeyboardInterrupt:
        # A parent that died cannot perform the final process-group sweep.
        # Do it here after closing the instance and removing our sockets.
        os.killpg(os.getpid(), signal.SIGKILL)
