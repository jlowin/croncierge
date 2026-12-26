"""Optional single-operator PostgreSQL storage for a broker and remote producers.

Use a dedicated database and direct connections (or session pooling). LISTEN and
the process ownership locks require a stable PostgreSQL session.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Generator, Iterable
from contextlib import contextmanager
from importlib import import_module
from typing import Any
from uuid import uuid4

from pydantic import SecretStr

from .sqlite import _SCHEMA, SQLStore, Transaction
from .store import AlreadyRunning

logger = logging.getLogger(__name__)

# Unlike a sequence, the high-water mark rolls back with the batch and is
# visible in the same snapshot as its entries, even after the last one expires.
# PostgreSQL coalesces identical notifications and sends them only on commit.
_SCHEMA_POSTGRES = """
    CREATE TABLE IF NOT EXISTS broker (
        id INTEGER PRIMARY KEY CHECK(id=1), epoch TEXT NOT NULL, seq BIGINT NOT NULL DEFAULT 0
    );
    CREATE OR REPLACE FUNCTION croncierge_next_seq() RETURNS BIGINT LANGUAGE SQL AS $$
        SELECT pg_notify('croncierge_events', '');
        UPDATE broker SET seq=seq+1 WHERE id=1 RETURNING seq;
    $$;
""" + _SCHEMA.format(sequence="BIGINT PRIMARY KEY DEFAULT croncierge_next_seq()")


def _driver():
    try:
        return import_module("psycopg")
    except ImportError:
        raise RuntimeError("Install croncierge[postgres] to use PostgreSQL.") from None


class _Transaction:
    """Adapt the shared store's question-mark bind syntax to psycopg."""

    def __init__(self, connection: Any):
        self.connection = connection

    def execute(self, query: str, params: tuple = ()):
        return self.connection.execute(query.replace("?", "%s"), params)

    def executemany(self, query: str, params: Iterable[tuple]):
        with self.connection.cursor() as cursor:
            cursor.executemany(query.replace("?", "%s"), params)

    def rollback(self) -> None:
        self.connection.rollback()


class PostgresStore(SQLStore):
    """One shared agenda. Workers open it with existing=True and never run DDL."""

    _head_query = "SELECT seq FROM broker WHERE id=1"

    def __init__(self, dsn: str, *, existing: bool = False):
        if not dsn.strip():
            raise ValueError("Provide a PostgreSQL connection string.")
        self._dsn = SecretStr(dsn)
        driver = _driver()
        try:
            with self._transaction(write=not existing) as db:
                if not existing:
                    db.execute(_SCHEMA_POSTGRES)
                    db.execute(
                        "INSERT INTO broker(id,epoch) VALUES(1,?) ON CONFLICT DO NOTHING",
                        (uuid4().hex,),
                    )
                db.execute("SELECT revision FROM feed_polls LIMIT 0")
                row = db.execute("SELECT epoch,seq FROM broker WHERE id=1").fetchone()
                if not row:
                    raise ValueError("Missing broker identity.")
                self.epoch = row[0]
        except (driver.Error, ValueError):
            raise ValueError(
                "Cannot open Croncierge PostgreSQL storage. Check configuration "
                "and permissions, and start the broker before running workers."
            ) from None

    def _connect(self, *, autocommit: bool = False):
        driver = _driver()
        try:
            return driver.connect(
                self._dsn.get_secret_value(), autocommit=autocommit, connect_timeout=10
            )
        except (driver.Error, ValueError):
            # libpq can include connection string fragments in diagnostics.
            raise RuntimeError(
                "Cannot connect to Croncierge PostgreSQL storage."
            ) from None

    @contextmanager
    def _transaction(
        self, *, write: bool = False
    ) -> Generator[Transaction, None, None]:
        with self._connect() as conn:
            if write:
                # Acquire before any reads. READ COMMITTED sees the preceding
                # writer's commits even if this transaction waited for the lock.
                conn.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                conn.execute("SET LOCAL lock_timeout = '10s'")
                conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended('croncierge:write', 0))"
                )
            else:
                conn.execute(
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
                )
            yield _Transaction(conn)

    @contextmanager
    def own_timer(self, *, suffix: str = ".lock") -> Generator[None, None, None]:
        """Keep the broker, poller and per-feed locks independent of writes."""
        with self._connect(autocommit=True) as conn:
            row = conn.execute(
                "SELECT pg_try_advisory_lock(hashtextextended(%s, 0))",
                ("croncierge:owner:" + self.epoch + suffix,),
            ).fetchone()
            if not row or not row[0]:
                raise AlreadyRunning(
                    "Another Croncierge process already holds this lock."
                )
            yield

    async def watch_polls(self, notify: Callable[[], None]) -> None:
        """Reconcile after LISTEN, on every wake and periodically if hints are lost."""
        driver = _driver()
        head = None
        while True:
            try:
                async with await driver.AsyncConnection.connect(
                    self._dsn.get_secret_value(), autocommit=True, connect_timeout=10
                ) as conn:
                    await conn.execute("LISTEN croncierge_events")
                    while True:
                        async with asyncio.timeout(10):
                            result = await conn.execute(self._head_query)
                            row = await result.fetchone()
                        if row and row[0] != head:
                            head = row[0]
                            notify()
                        async for _ in conn.notifies(timeout=30, stop_after=1):
                            pass
            except (driver.Error, TimeoutError):
                logger.warning("Lost PostgreSQL event listener. Reconnecting.")
                await asyncio.sleep(2)
