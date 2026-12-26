"""Feed settings, producer checkpoints and one ordered event log for SQLite and PostgreSQL."""

from __future__ import annotations

import json
import logging
import sqlite3
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable, Mapping
from contextlib import AbstractContextManager, closing
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any, Protocol
from uuid import uuid4

from fastmcp_events.extension import Event
from fastmcp_events.log import LogRead
from pydantic import TypeAdapter

from .definitions import ClockConfig, Definition
from .events import CLOCK_FIRED, ClockFired, FeedEvent, Published
from .feeds import _FORWARDED, FeedCheck, NamedEvent
from .messages import MESSAGE_EVENT
from .models import Context, Schedule, Topic
from .storage import History, StoredEvent
from .store import SQLiteFile

logger = logging.getLogger(__name__)


class Transaction(Protocol):
    """Shared DB-API subset. Question marks in SQL are bind parameters only."""

    def execute(self, query: str, params: tuple = (), /) -> Any: ...
    def executemany(self, query: str, params: Iterable[tuple], /) -> object: ...
    def rollback(self) -> None: ...


def _parse(name: str, identity: str, body: str) -> Definition:
    try:
        feed = Definition.model_validate_json(body)
    except ValueError:
        raise ValueError(f"Cannot read stored feed {name}.") from None
    if feed.name != name or feed.id != identity:
        raise ValueError(f"Stored feed identity does not match {name}.")
    return feed


def _lookup(db: Transaction, name: str, expected_id: str | None = None) -> Definition:
    row = db.execute(
        "SELECT id,body FROM feeds WHERE name=? AND state!='invalid'", (name,)
    ).fetchone()
    if row is None:
        alias = db.execute(
            "SELECT name FROM feeds WHERE state!='invalid' AND "
            "(catalog=? OR substr(catalog,1,?)=?) ORDER BY name LIMIT 1",
            (name, len(name) + 1, name + ":"),
        ).fetchone()
        if alias:
            raise ValueError(
                f"Source {name!r} is configured as {alias[0]!r}. Use that feed name."
            )
        raise ValueError(
            f"Feed {name!r} not found. Call list_feeds for existing names."
        )
    if expected_id is not None and expected_id != row[0]:
        raise ValueError(f"Feed {name!r} has been replaced. Get the new feed first.")
    return _parse(name, *row)


def _save(db: Transaction, feed: Definition, *, new: bool = False) -> None:
    deadline = (
        feed.clock.next_at.timestamp() if feed.clock and not feed.paused else None
    )
    ttl = feed.lifetime.total_seconds() if feed.lifetime else None
    state = "complete" if feed.completed_at else "paused" if feed.paused else "active"
    # Keep the original unique key at the default interval, including for
    # databases created before configurable feeds. ':' is never a source character.
    catalog = None
    if public := feed.public_source:
        source, seconds = public
        catalog = source.key
        if seconds != source.default_seconds:
            catalog += f":{float(seconds)}"
    fields = (feed.id, feed.model_dump_json(), state, deadline, ttl, catalog, feed.name)
    # Writers are serialized on both backends. Check catalog collisions before
    # updating, since an integrity error aborts the transaction on PostgreSQL.
    if catalog is not None:
        existing = db.execute(
            "SELECT name FROM feeds WHERE catalog=?", (catalog,)
        ).fetchone()
        if existing and (new or existing[0] != feed.name):
            raise ValueError(
                f"Catalog source {catalog.partition(':')[0]!r} already has a feed named "
                f"{existing[0]!r}. Call get_feed for its subscription."
            )
    if new:
        if not db.execute(
            "INSERT INTO feeds(id,body,state,deadline,ttl,catalog,name) "
            "VALUES(?,?,?,?,?,?,?) ON CONFLICT DO NOTHING",
            fields,
        ).rowcount:
            raise ValueError(
                f"Feed {feed.name!r} already exists. Call get_feed or choose a different name."
            )
    else:
        db.execute(
            "UPDATE feeds SET id=?,body=?,state=?,deadline=?,ttl=?,catalog=? WHERE name=?",
            fields,
        )


def _set_sources(db: Transaction, feed: Definition) -> None:
    db.execute("DELETE FROM routes WHERE target=?", (feed.name,))
    for source in feed.sources:
        _lookup(db, source)
        db.execute("INSERT INTO routes(source,target) VALUES(?,?)", (source, feed.name))
    # UNION visits a node once even if several routes lead to it.
    if db.execute(
        """
        WITH RECURSIVE downstream(name) AS (
            SELECT target FROM routes WHERE source=?
            UNION SELECT target FROM routes JOIN downstream ON source=downstream.name
        ) SELECT 1 FROM downstream WHERE name=?
    """,
        (feed.name, feed.name),
    ).fetchone():
        raise ValueError("Aggregate feeds cannot form a cycle.")


def _append(db: Transaction, item: StoredEvent, *, forwarded: bool = False) -> None:
    """Record each destination once. Every copy has its own expiry and identity."""
    if db.execute(
        "SELECT 1 FROM entries WHERE event_id=?", (item.event_id,)
    ).fetchone():
        return
    data = item.data
    stamp = item.timestamp.timestamp()
    targets = db.execute(
        """
        WITH RECURSIVE receivers(name) AS (
            VALUES(CAST(? AS TEXT))
            UNION
            SELECT target FROM routes JOIN receivers ON source=receivers.name
            JOIN feeds ON feeds.name=target WHERE state='active'
        ) SELECT name,id,ttl FROM receivers JOIN feeds USING(name) ORDER BY name!=?,name
    """,
        (data.feed, data.feed),
    )
    for name, identity, ttl in targets:
        event = item
        if name != data.feed:
            # An inbox may outlive the source's deduplication window.
            copy_id = f"{identity}:{sha256(item.event_id.encode()).hexdigest()}"
            if db.execute(
                "SELECT 1 FROM entries WHERE event_id=?", (copy_id,)
            ).fetchone():
                continue
            copy = data.model_copy(update={"feed": name, "source": data.feed})
            event = StoredEvent(event_id=copy_id, timestamp=item.timestamp, data=copy)
        db.execute(
            "INSERT INTO entries(feed,event_id,expires,body,forwarded) VALUES(?,?,?,?,?)",
            (
                name,
                event.event_id,
                stamp + ttl if ttl is not None else None,
                event.model_dump_json(),
                int(forwarded),
            ),
        )


def _legacy_schedule(db: Transaction, schedule: Schedule) -> Definition:
    """Preserve resolved times, including a snooze, without re-parsing relative rules."""
    name = schedule.name
    try:
        TypeAdapter(Topic).validate_python(name)
    except ValueError:
        name = f"clock-{schedule.id}"
    while db.execute("SELECT 1 FROM feeds WHERE name=?", (name,)).fetchone():
        name = f"clock-{uuid4().hex}"
    rule = schedule.rule
    config = ClockConfig(
        when=rule.when,
        timezone=rule.timezone,
        note=schedule.note,
        context=schedule.context,
        start=rule.first.isoformat() if rule.recurring else None,
        until=rule.until.isoformat() if rule.until else None,
    )
    return Definition(
        id=schedule.id,
        name=name,
        type="clock",
        clock=schedule,
        config=config.model_dump(mode="json"),
        paused=schedule.paused,
    )


_SCHEMA = """
        CREATE TABLE IF NOT EXISTS feeds (
            name TEXT PRIMARY KEY, id TEXT NOT NULL UNIQUE, body TEXT NOT NULL,
            state TEXT NOT NULL, deadline DOUBLE PRECISION, ttl DOUBLE PRECISION, catalog TEXT UNIQUE,
            position TEXT
        );
        CREATE INDEX IF NOT EXISTS feed_due ON feeds(deadline) WHERE deadline IS NOT NULL;
        CREATE INDEX IF NOT EXISTS feed_complete ON feeds(state) WHERE state='complete';
        CREATE TABLE IF NOT EXISTS feed_polls (
            id TEXT PRIMARY KEY REFERENCES feeds(id) ON DELETE CASCADE,
            revision INTEGER, cadence DOUBLE PRECISION NOT NULL, checked DOUBLE PRECISION, success DOUBLE PRECISION,
            retry_after DOUBLE PRECISION NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS declared_clocks (
            name TEXT PRIMARY KEY REFERENCES feeds(name) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS routes (
            source TEXT NOT NULL, target TEXT NOT NULL REFERENCES feeds(name) ON DELETE CASCADE,
            PRIMARY KEY(source,target)
        );
        CREATE INDEX IF NOT EXISTS routes_target ON routes(target);
        CREATE TABLE IF NOT EXISTS entries (
            seq {sequence}, feed TEXT NOT NULL REFERENCES feeds(name) ON DELETE CASCADE,
            event_id TEXT UNIQUE NOT NULL, expires DOUBLE PRECISION, body TEXT NOT NULL, forwarded INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS feed_history ON entries(feed,seq);
        CREATE INDEX IF NOT EXISTS feed_expiry ON entries(expires) WHERE expires IS NOT NULL;
    """


class SQLStore(ABC):
    """Common single-operator broker. Reads use a snapshot, writes serialize."""

    epoch: str
    _head_query: str

    @abstractmethod
    def _transaction(
        self, *, write: bool = False
    ) -> AbstractContextManager[Transaction]: ...

    @abstractmethod
    def own_timer(self, *, suffix: str = ".lock") -> AbstractContextManager[None]: ...

    def _legacy_tables(self, db: Transaction) -> set[str]:
        return set()

    def _head(self, db: Transaction) -> int:
        row = db.execute(self._head_query).fetchone()
        return row[0] if row else 0

    def install(
        self,
        definitions: list[Definition],
        *,
        expected_sources: set[tuple[str, str]] | None = None,
    ) -> list[Definition]:
        """Run under own_timer on startup. Adopt legacy rows and installed sources once."""
        with self._transaction(write=True) as db:
            for name, identity in expected_sources or ():
                _lookup(db, name, identity)
            tables = self._legacy_tables(db)
            new_routes = []
            for feed in definitions:
                old = db.execute(
                    "SELECT 1 FROM feeds WHERE name=?", (feed.name,)
                ).fetchone()
                if old:
                    previous = _lookup(db, feed.name)
                    if (
                        previous.type != feed.type
                        or previous.inbox != feed.inbox
                        or (
                            feed.type == "installed"
                            and previous.checkpoint_config != feed.checkpoint_config
                        )
                    ):
                        raise ValueError(
                            f"Feed {feed.name} conflicts with a saved feed."
                        )
                    # Operator choices govern direct publishing. Preserve current
                    # settings, progress, deadlines and any pause across restarts.
                    config = (
                        feed.config if feed.type == "installed" else previous.config
                    )
                    if (
                        previous.publishable != feed.publishable
                        or previous.config != config
                    ):
                        _save(
                            db,
                            previous.model_copy(
                                update={
                                    "publishable": feed.publishable,
                                    "config": config,
                                }
                            ),
                        )
                    continue
                _save(db, feed, new=True)
                if feed.sources:
                    new_routes.append(feed)
                if feed.type == "installed" and "feed_positions" in tables:
                    source = (
                        "fastmcp.released"
                        if feed.config.get("source") == "fastmcp"
                        else feed.name
                    )
                    db.execute(
                        "UPDATE feeds SET position=(SELECT position FROM feed_positions WHERE name=?) WHERE name=?",
                        (source, feed.name),
                    )
                    db.execute("DELETE FROM feed_positions WHERE name=?", (source,))
            # Keep completion even after the last event expires. Otherwise the
            # same Python declaration schedules a new alarm on every restart.
            db.executemany(
                "INSERT INTO declared_clocks(name) VALUES(?) ON CONFLICT DO NOTHING",
                ((f.name,) for f in definitions if f.type == "clock"),
            )
            # All sources exist before connecting them, in any insertion order.
            for feed in new_routes:
                _set_sources(db, feed)
            if "schedules" in tables:
                for key, body in db.execute("SELECT id,body FROM schedules").fetchall():
                    try:
                        item = _legacy_schedule(db, Schedule.from_record(key, body))
                    except ValueError:
                        logger.error("Ignoring unreadable legacy schedule %s", key)
                        continue
                    _save(db, item, new=True)
                    db.execute("DELETE FROM schedules WHERE id=?", (key,))
            return [_lookup(db, f.name) for f in definitions]

    def create(self, definition: Definition, *, preview: bool = False) -> Definition:
        with self._transaction(write=True) as db:
            _save(db, definition, new=True)
            if definition.sources:
                _set_sources(db, definition)
            if preview:
                # Validate every constraint against the same database snapshot.
                db.rollback()
        return definition

    def replace(self, previous: Definition, updated: Definition) -> Definition:
        if (previous.name, previous.id, previous.type, previous.inbox) != (
            updated.name,
            updated.id,
            updated.type,
            updated.inbox,
        ):
            raise ValueError("Feed identity, type and inbox mode are fixed.")
        with self._transaction(write=True) as db:
            if _lookup(db, previous.name) != previous:
                raise ValueError(
                    "This feed changed concurrently. Read it again and retry."
                )
            _save(db, updated)
            if previous.sources != updated.sources:
                _set_sources(db, updated)
            if previous.checkpoint_config != updated.checkpoint_config:
                db.execute(
                    "UPDATE feeds SET position=NULL WHERE name=?", (updated.name,)
                )
                db.execute("DELETE FROM feed_polls WHERE id=?", (updated.id,))
        return updated

    def get(self, name: str, *, expected_id: str | None = None) -> Definition:
        with self._transaction() as db:
            return _lookup(db, name, expected_id)

    def list_feeds(self) -> list[Definition]:
        feeds = []
        with self._transaction() as db:
            for name, identity, body in db.execute(
                "SELECT name,id,body FROM feeds WHERE state!='invalid' ORDER BY name"
            ):
                try:
                    feeds.append(_parse(name, identity, body))
                except ValueError:
                    logger.error("Ignoring unreadable feed %s", name)
        return feeds

    def delete(self, name: str, *, expected_id: str | None = None) -> bool:
        with self._transaction(write=True) as db:
            return (
                db.execute(
                    "DELETE FROM feeds WHERE name=? AND (CAST(? AS TEXT) IS NULL OR id=?)",
                    (name, expected_id, expected_id),
                ).rowcount
                == 1
            )

    def tick(self, now: datetime) -> tuple[int, datetime | None]:
        """Commit the event and the next deadline in the same transaction."""
        count = 0
        with self._transaction(write=True) as db:
            db.execute("DELETE FROM entries WHERE expires<=?", (now.timestamp(),))
            db.execute("""DELETE FROM feeds WHERE state='complete' AND ttl IS NOT NULL
                AND NOT EXISTS(SELECT 1 FROM declared_clocks WHERE name=feeds.name)
                AND NOT EXISTS(SELECT 1 FROM entries WHERE feed=feeds.name)""")
            rows = db.execute(
                """SELECT name,id,body FROM feeds WHERE deadline<=?
                ORDER BY deadline,name LIMIT 128""",
                (now.timestamp(),),
            ).fetchall()
            for name, identity, body in rows:
                try:
                    feed = _parse(name, identity, body)
                    following = feed.advance(now)
                    clock = feed.clock
                    if clock is None:
                        raise ValueError("Missing clock.")
                    payload = ClockFired(
                        scheduled_for=clock.next_at,
                        note=clock.note,
                        context=clock.context,
                    )
                    item = StoredEvent(
                        event_id=f"{clock.id}:{clock.next_at.isoformat()}",
                        timestamp=now,
                        data=FeedEvent.wrap(name, NamedEvent(CLOCK_FIRED, payload)),
                    )
                except (ValueError, OverflowError):
                    db.execute(
                        "UPDATE feeds SET state='invalid',deadline=NULL WHERE name=?",
                        (name,),
                    )
                    logger.error("Quarantining unreadable clock %s", name)
                    continue
                _append(db, item)
                _save(db, following)
                count += 1
            (deadline,) = db.execute("""SELECT MIN(due) FROM (
                SELECT MIN(deadline) AS due FROM feeds WHERE deadline IS NOT NULL
                UNION ALL SELECT MIN(expires) FROM entries WHERE expires IS NOT NULL
            ) AS deadlines""").fetchone()
        return count, datetime.fromtimestamp(
            deadline, UTC
        ) if deadline is not None else None

    def publish(
        self,
        name: str,
        message: str,
        *,
        context: Context | None = None,
        now: datetime,
        event_id: str | None = None,
        expected_id: str | None = None,
        can_publish: Callable[[Definition], bool] | None = None,
    ) -> StoredEvent:
        payload = Published(message=message, context=context or {})
        event = StoredEvent(
            event_id=event_id or uuid4().hex,
            timestamp=now,
            data=FeedEvent.wrap(name, NamedEvent(MESSAGE_EVENT, payload)),
        )
        with self._transaction(write=True) as db:
            feed = _lookup(db, name, expected_id)
            allowed = can_publish(feed) if can_publish is not None else feed.publishable
            if not allowed or feed.paused or feed.completed_at:
                raise ValueError("Publish requires an active, publishable feed.")
            _append(db, event)
        return event

    def schedule_polls(self, active: list[tuple[Definition, float]]) -> None:
        """Only the broker enables sources. Preserve progress through disable/resume."""
        with self._transaction(write=True) as db:
            db.execute("UPDATE feed_polls SET revision=NULL WHERE revision IS NOT NULL")
            db.executemany(
                """INSERT INTO feed_polls(id,revision,cadence)
                   SELECT id,?,? FROM feeds WHERE id=? AND state='active'
                   ON CONFLICT(id) DO UPDATE SET revision=excluded.revision,
                   cadence=excluded.cadence""",
                ((feed.revision, every, feed.id) for feed, every in active),
            )

    def registered_polls(
        self, *, pending: bool = False
    ) -> list[tuple[Definition, float]]:
        """Snapshot enabled checks. Only their identities and timing leave the store."""
        with self._transaction() as db:
            rows = db.execute(
                """SELECT name,id,body,revision,cadence FROM feeds JOIN feed_polls USING(id)
                   WHERE state='active' AND revision IS NOT NULL"""
                + (" AND checked IS NULL" if pending else "")
                + " ORDER BY id"
            )
            active = []
            for name, identity, body, revision, every in rows:
                try:
                    feed = _parse(name, identity, body)
                except ValueError:
                    logger.error("Ignoring unreadable poll source %s", name)
                    continue
                if feed.revision == revision:
                    active.append((feed, every))
            return active

    def poll_target(
        self, identity: str, revision: int, every: float
    ) -> tuple[Definition, str | None, float | None, float] | None:
        """Fence outdated Dagster definitions before doing any upstream I/O."""
        with self._transaction() as db:
            row = db.execute(
                """SELECT name,body,position,checked,retry_after
                   FROM feeds JOIN feed_polls USING(id)
                   WHERE id=? AND state='active' AND revision=? AND cadence=?""",
                (identity, revision, every),
            ).fetchone()
        if row is None:
            return None
        feed = _parse(row[0], identity, row[1])
        if feed.revision != revision:
            return None
        return feed, row[2], row[3], row[4]

    def due_polls(self, now: float, limit: int) -> list[tuple[Definition, str | None]]:
        with self._transaction() as db:
            rows = db.execute(
                """SELECT name,id,body,position,revision FROM feeds JOIN feed_polls USING(id)
                   WHERE state='active' AND revision IS NOT NULL AND retry_after<=?
                   AND (checked IS NULL OR checked+cadence<=?)
                   ORDER BY checked+cadence NULLS FIRST,id""",
                (now, now),
            )
            due = []
            for name, identity, body, position, revision in rows:
                try:
                    feed = _parse(name, identity, body)
                except ValueError:
                    logger.error("Ignoring unreadable poll source %s", name)
                    continue
                if feed.revision == revision:
                    due.append((feed, position))
                    if len(due) == limit:
                        break
            return due

    def inherited_deadline(self, feed: Definition, every: float) -> float:
        """Keep the sensor's upstream backoff when returning to local execution."""
        with self._transaction() as db:
            row = db.execute(
                "SELECT checked,retry_after FROM feed_polls WHERE id=?",
                (feed.id,),
            ).fetchone()
        return max(row[0] + every, row[1]) if row and row[0] else 0.0

    def poll_status(self, feed: Definition) -> FeedCheck | None:
        with self._transaction() as db:
            row = db.execute(
                "SELECT checked,success,body FROM feed_polls JOIN feeds USING(id) WHERE id=?",
                (feed.id,),
            ).fetchone()
        if row is None or row[0] is None:
            return None
        # An edit receipt is prepared before the new definition commits.
        if (
            _parse(feed.name, feed.id, row[2]).checkpoint_config
            != feed.checkpoint_config
        ):
            return None
        return FeedCheck(
            status="ok" if row[0] == row[1] else "retrying",
            last_success_at=datetime.fromtimestamp(row[1], UTC) if row[1] else None,
        )

    def position(self, definition: Definition) -> str | None:
        with self._transaction() as db:
            row = db.execute(
                "SELECT position FROM feeds WHERE id=?", (definition.id,)
            ).fetchone()
            return row[0] if row else None

    def record(
        self,
        definition: Definition,
        items: Mapping[str, FeedEvent],
        *,
        previous: str | None,
        position: str | None,
        now: datetime,
        forwarded: bool = False,
        poll_retry_after: float | None = None,
    ) -> bool:
        """Compare the source state after I/O so a stale poll cannot publish."""
        with self._transaction(write=True) as db:
            row = db.execute(
                "SELECT body,position,state FROM feeds WHERE name=? AND id=?",
                (definition.name, definition.id),
            ).fetchone()
            if (
                not row
                or row[2] != "active"
                or row[1] != previous
                or _parse(definition.name, definition.id, row[0]) != definition
            ):
                return False
            if poll_retry_after is not None:
                # One atomic acknowledgement covers the check, cursor and all events.
                stamp = now.timestamp()
                if not db.execute(
                    """UPDATE feed_polls SET checked=?,retry_after=?,
                       success=CASE WHEN ?=0 THEN ? ELSE success END
                       WHERE id=? AND revision=?""",
                    (
                        stamp,
                        poll_retry_after,
                        poll_retry_after,
                        stamp,
                        definition.id,
                        definition.revision,
                    ),
                ).rowcount:
                    return False
            # Different sources may reuse the same upstream item ID after a
            # configuration change. Pause/resume must preserve the namespace.
            namespace = json.dumps(definition.checkpoint_config, sort_keys=True)
            for key, data in items.items():
                if data.feed != definition.name or data.source is not None or not key:
                    raise ValueError("An upstream feed can only emit its own events.")
                digest = sha256(f"{namespace}\0{key}".encode()).hexdigest()
                event = StoredEvent(
                    event_id=f"{definition.id}:{digest}", timestamp=now, data=data
                )
                _append(db, event, forwarded=forwarded)
            db.execute(
                "UPDATE feeds SET position=? WHERE id=?", (position, definition.id)
            )
        return True

    def history(
        self,
        name: str,
        *,
        now: datetime,
        limit: int = 50,
        after: str | None = None,
        expected_id: str | None = None,
    ) -> History:
        if not 1 <= limit <= 100:
            raise ValueError("Use a page size between 1 and 100.")
        with self._transaction() as db:
            feed = _lookup(db, name, expected_id)
            start = 0
            if after is not None:
                identity, _, value = after.rpartition(":")
                if identity != feed.id or not _valid_number(value):
                    raise ValueError("Use a history cursor returned for this feed.")
                start = int(value)
            rows = db.execute(
                """SELECT seq,body FROM entries WHERE feed=? AND seq>?
                AND (expires IS NULL OR expires>?) ORDER BY seq LIMIT ?""",
                (name, start, now.timestamp(), limit + 1),
            ).fetchall()
        return History(
            events=[StoredEvent.model_validate_json(body) for _, body in rows[:limit]],
            next_cursor=f"{feed.id}:{rows[limit - 1][0]}"
            if len(rows) > limit
            else None,
        )

    def delete_event(
        self, name: str, event_id: str, *, expected_id: str | None = None
    ) -> bool:
        with self._transaction(write=True) as db:
            if not _lookup(db, name, expected_id).inbox:
                raise ValueError("Only an inbox supports deleting individual events.")
            return (
                db.execute(
                    "DELETE FROM entries WHERE feed=? AND event_id=?", (name, event_id)
                ).rowcount
                == 1
            )

    def head(self) -> str:
        with self._transaction() as db:
            return f"{self.epoch}:{self._head(db)}"

    def read(self, cursor: str, *, count: int, now: datetime) -> LogRead:
        """Use the insertion sequence even when the last entry has expired."""
        epoch, _, value = cursor.rpartition(":")
        truncated = epoch != self.epoch or not _valid_number(value)
        start = 0 if truncated else int(value)
        with self._transaction() as db:
            end = self._head(db)
            if start > end:
                start, truncated = end, True
            rows = db.execute(
                """SELECT seq,body,forwarded FROM entries WHERE seq>?
                AND (expires IS NULL OR expires>?) ORDER BY seq LIMIT ?""",
                (start, now.timestamp(), count + 1),
            ).fetchall()
        entries = []
        previous = start
        for seq, body, forwarded in rows[:count]:
            truncated |= seq != previous + 1
            previous = seq
            try:
                item = StoredEvent.model_validate_json(body)
            except ValueError:
                logger.error("Skipping unreadable event at position %s", seq)
                truncated = True
                continue
            event = Event(
                event_id=item.event_id,
                timestamp=item.timestamp,
                data=item.data.model_dump(mode="json"),
                meta={_FORWARDED: True} if forwarded else None,
            )
            entries.append((f"{self.epoch}:{seq}", event))
        more = len(rows) > count
        if not more:
            truncated |= previous < end
        return LogRead(
            entries=entries,
            start=f"{self.epoch}:{start}",
            cursor=f"{self.epoch}:{previous if more else end}",
            truncated=truncated,
            more=more,
        )


class SQLiteStore(SQLiteFile, SQLStore):
    """A single running server with concurrent transactional readers and writers."""

    _head_query = "SELECT seq FROM sqlite_sequence WHERE name='entries'"
    _schema = """
        CREATE TABLE IF NOT EXISTS broker (id INTEGER PRIMARY KEY CHECK(id=1), epoch TEXT NOT NULL);
        INSERT OR IGNORE INTO broker VALUES(1, lower(hex(randomblob(12))));
    """ + _SCHEMA.format(sequence="INTEGER PRIMARY KEY AUTOINCREMENT")

    def __init__(self, path: str | Path, *, existing: bool = False):
        if existing:
            # A sensor must never create a database or migrate an unrelated file.
            self.path = Path(path).expanduser().resolve()
            try:
                with closing(
                    sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)
                ) as db:
                    db.execute("SELECT revision FROM feed_polls LIMIT 0")
                    (self.epoch,) = db.execute("SELECT epoch FROM broker").fetchone()
            except (sqlite3.Error, TypeError, ValueError):
                raise ValueError(
                    "Start Croncierge first and check CRONCIERGE_DB."
                ) from None
            return
        super().__init__(path)
        with self._transaction() as db:
            (self.epoch,) = db.execute("SELECT epoch FROM broker").fetchone()

    def _legacy_tables(self, db: Transaction) -> set[str]:
        return {
            row[0]
            for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }


def _valid_number(value: str) -> bool:
    return (
        value.isascii() and value.isdigit() and len(value) <= 19 and int(value) < 2**63
    )
