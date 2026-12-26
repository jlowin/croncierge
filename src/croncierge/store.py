"""Single-agenda persistence. The sender runs after the claim commits."""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Callable, Generator
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

from .models import Schedule

logger = logging.getLogger(__name__)


class Book(Protocol):
    def list_schedules(
        self,
        *,
        topic: str | None,
        include_paused: bool,
        schedule_id: str | None,
        limit: int,
        offset: int,
    ) -> list[Schedule]: ...
    def change(
        self, schedule_id: str, edit: Callable[[Schedule], Schedule]
    ) -> Schedule: ...
    def cancel(self, schedule_id: str) -> bool: ...


class AlreadyRunning(RuntimeError):
    """Another process holds this broker or feed lock."""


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
            db.execute("PRAGMA journal_mode=WAL")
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
                raise AlreadyRunning(
                    f"Another Croncierge server already runs {path}. "
                    "Connect both clients to one HTTP server or choose a different --db."
                ) from None
            yield

    @contextmanager
    def _transaction(
        self, *, write: bool = False
    ) -> Generator[sqlite3.Connection, None, None]:
        with closing(sqlite3.connect(self.path, timeout=10)) as db, db:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db


class SQLiteBook(SQLiteFile):
    _schema = """
        CREATE TABLE IF NOT EXISTS schedules (
            id TEXT PRIMARY KEY,
            topic TEXT NOT NULL,
            deadline REAL,
            body TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS next_due ON schedules(deadline)
            WHERE deadline IS NOT NULL;
        CREATE TABLE IF NOT EXISTS quarantined_schedules (
            id TEXT PRIMARY KEY,
            body TEXT NOT NULL,
            quarantined_at REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS feed_positions (
            name TEXT PRIMARY KEY,
            position TEXT NOT NULL
        );
    """

    @staticmethod
    def _save(
        db: sqlite3.Connection, schedule: Schedule, *, create: bool = False
    ) -> None:
        deadline = None if schedule.paused else schedule.next_at.timestamp()
        values = schedule.topic, deadline, schedule.model_dump_json(), schedule.id
        if create:
            db.execute(
                "INSERT INTO schedules(topic,deadline,body,id) VALUES(?,?,?,?)", values
            )
        else:
            db.execute(
                "UPDATE schedules SET topic=?,deadline=?,body=? WHERE id=?", values
            )

    def create(self, schedule: Schedule) -> Schedule:
        with self._transaction(write=True) as db:
            self._save(db, schedule, create=True)
        return schedule

    def feed_position(self, name: str) -> str | None:
        with self._transaction() as db:
            row = db.execute(
                "SELECT position FROM feed_positions WHERE name=?", (name,)
            ).fetchone()
            return row[0] if row else None

    def save_feed_position(self, name: str, position: str) -> None:
        with self._transaction(write=True) as db:
            db.execute(
                """INSERT INTO feed_positions(name,position) VALUES(?,?)
                ON CONFLICT(name) DO UPDATE SET position=excluded.position""",
                (name, position),
            )

    def list_schedules(
        self,
        *,
        topic: str | None = None,
        include_paused: bool = True,
        schedule_id: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[Schedule]:
        with self._transaction() as db:
            rows = db.execute(
                """
                SELECT id,body FROM schedules WHERE (? IS NULL OR topic=?)
                AND (? IS NULL OR id=?) AND (? OR deadline IS NOT NULL)
                ORDER BY deadline IS NULL, deadline,id LIMIT ? OFFSET ?
            """,
                (topic, topic, schedule_id, schedule_id, include_paused, limit, offset),
            )
            return [Schedule.from_record(key, body) for key, body in rows]

    def change(
        self, schedule_id: str, edit: Callable[[Schedule], Schedule]
    ) -> Schedule:
        with self._transaction(write=True) as db:
            row = db.execute(
                "SELECT body FROM schedules WHERE id=?", (schedule_id,)
            ).fetchone()
            if not row:
                raise ValueError("Schedule not found.")
            schedule = edit(Schedule.from_record(schedule_id, row[0]))
            self._save(db, schedule)
            return schedule

    def cancel(self, schedule_id: str) -> bool:
        with self._transaction(write=True) as db:
            if db.execute("DELETE FROM schedules WHERE id=?", (schedule_id,)).rowcount:
                return True
            return (
                db.execute(
                    "DELETE FROM quarantined_schedules WHERE id=?", (schedule_id,)
                ).rowcount
                == 1
            )

    def take_due(
        self, now: datetime, started_at: datetime
    ) -> tuple[list[Schedule], datetime | None]:
        """Claim each due schedule once, including those overdue at startup."""
        fired = []
        with self._transaction(write=True) as db:
            rows = db.execute(
                """
                SELECT id,body FROM schedules WHERE deadline <= ? ORDER BY deadline,id LIMIT 128
            """,
                (now.timestamp(),),
            ).fetchall()
            for key, body in rows:
                try:
                    schedule = Schedule.from_record(key, body)
                    following = schedule.advance(now)
                except (ValueError, OverflowError):
                    # Keep the original bytes for repair. A database failure still
                    # rolls back the entire claim, including this move.
                    db.execute(
                        "INSERT INTO quarantined_schedules(id,body,quarantined_at) VALUES(?,?,?)",
                        (key, body, now.timestamp()),
                    )
                    db.execute("DELETE FROM schedules WHERE id=?", (key,))
                    logger.error("Quarantining unreadable schedule %s", key)
                    continue
                if schedule.next_at < started_at:
                    logger.info(
                        "Recovering overdue schedule %s on startup", schedule.id
                    )
                fired.append(schedule)
                if following:
                    self._save(db, following)
                else:
                    db.execute("DELETE FROM schedules WHERE id=?", (schedule.id,))
            (deadline,) = db.execute(
                "SELECT MIN(deadline) FROM schedules WHERE deadline IS NOT NULL"
            ).fetchone()
        return fired, datetime.fromtimestamp(
            deadline, UTC
        ) if deadline is not None else None
