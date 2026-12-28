"""Single-agenda persistence. The sender runs after the claim commits."""

from __future__ import annotations

import logging
import sqlite3
import time
from collections.abc import Generator
from contextlib import closing, contextmanager
from pathlib import Path

logger = logging.getLogger(__name__)


class AlreadyRunning(RuntimeError):
    """Another process holds this broker or feed lock."""


def _use_wal(db: sqlite3.Connection) -> None:
    """SQLite's own timeout doesn't cover this switch, so two servers that create the
    same file at once can collide here."""
    deadline = time.monotonic() + 10
    while True:
        try:
            db.execute("PRAGMA journal_mode=WAL")
            return
        except sqlite3.OperationalError as error:
            busy = error.sqlite_errorcode & 0xFF == sqlite3.SQLITE_BUSY
            if not busy or time.monotonic() > deadline:
                raise
        time.sleep(0.02)


class SQLiteFile:
    """Connection and single-process ownership shared by both database formats."""

    _schema: str

    def __init__(self, path: str | Path):
        self.path = Path(path).expanduser()
        if str(self.path) == ":memory:":
            raise ValueError("Use a file for the schedule database.")
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.path.touch(mode=0o600, exist_ok=True)
        with closing(sqlite3.connect(self.path)) as db:
            _use_wal(db)
            db.executescript(self._schema)

    @contextmanager
    def own_timer(self, *, suffix: str = ".lock") -> Generator[None, None, None]:
        """Hold a process lock without blocking writes to the agenda itself."""
        # SQLite's file lock is released by the OS even on a crash. Never unlink
        # the sidecar, since another process might already have it open.
        path = self.path.resolve()
        with closing(
            sqlite3.connect(path.with_name(path.name + suffix), timeout=0)
        ) as lock:
            try:
                lock.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as error:
                if error.sqlite_errorcode not in (
                    sqlite3.SQLITE_BUSY,
                    sqlite3.SQLITE_LOCKED,
                ):
                    raise
                raise AlreadyRunning(self._occupied(path, suffix)) from None
            yield

    @staticmethod
    def _address_file(path: Path) -> Path:
        return path.with_name(path.name + ".address")

    def announce(self, address: str | None) -> None:
        """Record where agents reach the server that holds the lock, for anyone
        who tries to start another. Call only while holding it."""
        file = self._address_file(self.path.resolve())
        if address:
            file.write_text(address, encoding="utf-8")
        else:
            file.unlink(missing_ok=True)

    def _occupied(self, path: Path, suffix: str) -> str:
        if suffix != ".lock":
            return (
                f"Another Croncierge process is still using {path}. "
                "Try again in a few seconds."
            )
        try:
            address = self._address_file(path).read_text(encoding="utf-8")
        except OSError:
            address = ""
        if not address:
            return (
                f"Croncierge is already running with {path}. "
                "Stop it first, or choose a different --db."
            )
        return (
            f"Croncierge is already running at {address}\n"
            "Connect every agent to that address to share messages and schedules.\n"
            "To run a separate server, choose a different --db and --port."
        )

    @contextmanager
    def _transaction(
        self, *, write: bool = False
    ) -> Generator[sqlite3.Connection, None, None]:
        with closing(sqlite3.connect(self.path, timeout=10)) as db, db:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db
