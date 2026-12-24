import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime, timedelta

import pytest

from croncierge import Clock, Croncierge, Feed
from croncierge.definitions import Definition
from croncierge.events import CLOCK_FIRED, ClockFired, FeedEvent
from croncierge.messages import MESSAGE_EVENT
from croncierge.models import Schedule
from croncierge.sqlite import SQLiteStore
from croncierge.store import SQLiteBook

NOW = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture
def store(tmp_path):
    return SQLiteStore(tmp_path / "broker.db")


def test_definitions_events_and_resume_cursor_survive_reopen(tmp_path):
    path = tmp_path / "broker.db"
    first = SQLiteStore(path)
    topic = first.create(Definition.create("news", now=NOW))
    cursor = first.head()
    published = first.publish("news", "hello", now=NOW)

    reopened = SQLiteStore(path)
    assert reopened.get("news") == topic
    assert (reopened.history("news", now=NOW)).events[0] == published
    resumed = reopened.read(cursor, count=10, now=NOW)
    assert not resumed.truncated
    assert [event.event_id for _, event in resumed.entries] == [published.event_id]


def test_stale_replace_does_not_overwrite_newer_definition(store):
    original = store.create(Definition.create("news", now=NOW))
    paused = original.update(paused=True, now=NOW)
    stale = original.update(retention="1h", now=NOW)

    store.replace(original, paused)
    with pytest.raises(ValueError):
        store.replace(original, stale)
    assert store.get("news") == paused


def test_two_stores_cannot_fire_same_clock_twice(tmp_path):
    path = tmp_path / "broker.db"
    first, second = SQLiteStore(path), SQLiteStore(path)
    first.create(
        Definition.create("alarm", type="clock", config={"when": "in 1m"}, now=NOW)
    )
    due = NOW + timedelta(minutes=1)

    with ThreadPoolExecutor(max_workers=2) as workers:
        first_tick = workers.submit(first.tick, due)
        second_tick = workers.submit(second.tick, due)
        ticks = [first_tick.result(), second_tick.result()]

    assert sorted(count for count, _ in ticks) == [0, 1]
    page = second.history("alarm", now=due)
    assert [event.data.type for event in page.events] == [CLOCK_FIRED]


def test_late_one_shot_fires_with_original_scheduled_time(store):
    store.create(
        Definition.create(
            "alarm", type="clock", config={"when": "in 1m", "note": "check"}, now=NOW
        )
    )
    late = NOW + timedelta(days=2)

    count, _ = store.tick(late)

    assert count == 1
    [event] = (store.history("alarm", now=late)).events
    assert ClockFired.model_validate(event.data.payload) == ClockFired(
        scheduled_for=NOW + timedelta(minutes=1), note="check", context={}
    )
    assert (store.get("alarm")).completed_at == late


def test_late_recurring_clock_coalesces_and_keeps_its_cadence(store):
    store.create(
        Definition.create("pulse", type="clock", config={"when": "every 1m"}, now=NOW)
    )
    late = NOW + timedelta(minutes=4, seconds=25)
    next_due = NOW + timedelta(minutes=5)

    assert store.tick(late) == (1, next_due)
    assert store.tick(late) == (0, next_due)
    page = store.history("pulse", now=late)
    assert len(page.events) == 1
    clock = store.get("pulse").clock
    assert clock is not None
    assert clock.next_at == next_due


def test_completed_regular_clock_is_deleted_when_event_expires(store):
    store.create(
        Definition.create(
            "alarm", type="clock", config={"when": "in 1m"}, retention="10s", now=NOW
        )
    )
    due = NOW + timedelta(minutes=1)
    expires = due + timedelta(seconds=10)
    store.tick(due)

    assert store.get("alarm").completed_at == due
    assert len(store.history("alarm", now=due).events) == 1

    store.tick(expires)
    with pytest.raises(ValueError):
        store.get("alarm")


def test_completed_inbox_clock_survives_until_explicit_feed_deletion(store):
    store.create(
        Definition.create(
            "alarm", type="clock", config={"when": "in 1m"}, inbox=True, now=NOW
        )
    )
    due = NOW + timedelta(minutes=1)
    later = due + timedelta(days=2)
    store.tick(due)
    store.tick(later)

    assert store.get("alarm").completed_at == due
    assert len(store.history("alarm", now=later).events) == 1
    assert store.delete("alarm")
    assert not store.delete("alarm")
    with pytest.raises(ValueError):
        store.get("alarm")


def test_tick_includes_next_event_cleanup_in_deadline(store):
    store.create(Definition.create("short", retention="10s", now=NOW))
    store.create(Definition.create("long", retention="1m", now=NOW))
    store.publish("short", "quickly expires", now=NOW)
    kept = store.publish("long", "still available", now=NOW)
    short_expiry = NOW + timedelta(seconds=10)

    assert store.tick(NOW) == (0, short_expiry)
    assert store.tick(short_expiry) == (0, NOW + timedelta(minutes=1))
    assert not (store.history("short", now=short_expiry)).events
    assert list((store.history("long", now=short_expiry)).events) == [kept]


def test_delete_event_is_scoped_to_its_inbox(store):
    for name in ("inbox-a", "inbox-b"):
        store.create(Definition.create(name, inbox=True, now=NOW))
    published = store.publish("inbox-a", "private to a", now=NOW)

    assert not store.delete_event("inbox-b", published.event_id)
    assert list((store.history("inbox-a", now=NOW)).events) == [published]
    assert store.delete_event("inbox-a", published.event_id)
    assert not (store.history("inbox-a", now=NOW)).events


def test_delete_event_rejects_non_inbox_feed(store):
    store.create(Definition.create("regular", now=NOW))
    published = store.publish("regular", "keep me", now=NOW)

    with pytest.raises(ValueError):
        store.delete_event("regular", published.event_id)
    assert list((store.history("regular", now=NOW)).events) == [published]


def test_publish_to_empty_topic_wraps_message_and_context(store):
    store.create(Definition.create("news", now=NOW))

    event = store.publish("news", "hello", context={"key": 42}, now=NOW)

    assert event.data.feed == "news"
    assert event.data.type == MESSAGE_EVENT
    assert event.data.source is None
    assert event.data.payload == {"message": "hello", "context": {"key": 42}}


@pytest.mark.parametrize(
    ("kind", "config"),
    [("clock", {"when": "in 1m"}), ("aggregate", {"sources": ["source"]})],
)
def test_publish_rejects_non_topic_types(store, kind, config):
    store.create(Definition.create("source", now=NOW))
    store.create(Definition.create("destination", type=kind, config=config, now=NOW))

    with pytest.raises(ValueError):
        store.publish("destination", "message", now=NOW)
    assert not (store.history("destination", now=NOW)).events


def test_publish_rejects_paused_topic(store):
    topic = store.create(Definition.create("news", now=NOW))
    store.replace(topic, topic.update(paused=True, now=NOW))

    with pytest.raises(ValueError):
        store.publish("news", "message", now=NOW)
    assert not (store.history("news", now=NOW)).events


def test_aggregate_create_requires_existing_sources(store):
    aggregate = Definition.create(
        "combined", type="aggregate", config={"sources": ["missing"]}, now=NOW
    )

    with pytest.raises(ValueError):
        store.create(aggregate)
    with pytest.raises(ValueError):
        store.get("combined")


@pytest.mark.parametrize("bad_source", ["missing", "downstream"])
def test_aggregate_update_rejects_unknown_sources_and_indirect_cycles(
    store, bad_source
):
    store.create(Definition.create("origin", now=NOW))
    upstream = store.create(
        Definition.create(
            "upstream", type="aggregate", config={"sources": ["origin"]}, now=NOW
        )
    )
    store.create(
        Definition.create(
            "downstream", type="aggregate", config={"sources": ["upstream"]}, now=NOW
        )
    )
    updated = upstream.update(config={"sources": [bad_source]}, now=NOW)

    with pytest.raises(ValueError):
        store.replace(upstream, updated)
    assert store.get("upstream") == upstream


def test_aggregate_diamond_delivers_once_with_original_source(store):
    store.create(Definition.create("origin", now=NOW))
    for name, sources in (
        ("left", ["origin"]),
        ("right", ["origin"]),
        ("combined", ["left", "right"]),
    ):
        store.create(
            Definition.create(
                name, type="aggregate", config={"sources": sources}, now=NOW
            )
        )

    published = store.publish("origin", "new message", now=NOW)

    [forwarded] = (store.history("combined", now=NOW)).events
    assert forwarded.data.feed == "combined"
    assert forwarded.data.source == "origin"
    assert forwarded.data.payload == published.data.payload


def test_aggregate_creation_does_not_backfill_source_history(store):
    store.create(Definition.create("origin", now=NOW))
    store.publish("origin", "before aggregation", now=NOW)
    store.create(
        Definition.create(
            "combined", type="aggregate", config={"sources": ["origin"]}, now=NOW
        )
    )
    store.publish("origin", "after aggregation", now=NOW)

    page = store.history("combined", now=NOW)
    assert [event.data.payload["message"] for event in page.events] == [
        "after aggregation"
    ]


@pytest.mark.parametrize("discard", ["expire", "delete"])
def test_aggregate_inbox_retains_its_copy_after_source_event_is_gone(store, discard):
    store.create(Definition.create("origin", retention="1s", now=NOW))
    store.create(
        Definition.create(
            "inbox",
            type="aggregate",
            config={"sources": ["origin"]},
            inbox=True,
            now=NOW,
        )
    )
    published = store.publish("origin", "keep this in inbox", now=NOW)
    later = NOW + timedelta(seconds=2)

    if discard == "expire":
        store.tick(later)
        assert not (store.history("origin", now=later)).events
    else:
        assert store.delete("origin")

    [copy] = (store.history("inbox", now=later)).events
    assert copy.data.source == "origin"
    assert copy.data.payload == published.data.payload


def test_history_pages_in_order_without_repeating_items(store):
    store.create(Definition.create("news", now=NOW))
    earlier = store.publish("news", "first", now=NOW)
    later = store.publish("news", "second", now=NOW)

    first = store.history("news", now=NOW, limit=1)
    assert list(first.events) == [earlier]
    assert first.next_cursor
    second = store.history("news", now=NOW, limit=1, after=first.next_cursor)
    assert list(second.events) == [later]
    assert second.next_cursor is None


def test_log_read_of_malformed_cursor_flags_truncation(store):
    store.create(Definition.create("news", now=NOW))
    retained = store.publish("news", "still available", now=NOW)

    page = store.read("malformed cursor", count=10, now=NOW)

    assert page.truncated
    assert [event.event_id for _, event in page.entries] == [retained.event_id]


def test_log_read_of_stale_cursor_replays_retained_events(store):
    store.create(Definition.create("short", retention="1s", now=NOW))
    store.create(Definition.create("long", now=NOW))
    stale = store.head()
    store.publish("short", "gone", now=NOW)
    retained = store.publish("long", "still available", now=NOW)
    later = NOW + timedelta(seconds=2)
    store.tick(later)

    page = store.read(stale, count=10, now=later)

    assert page.truncated
    assert [event.event_id for _, event in page.entries] == [retained.event_id]


def test_log_paging_preserves_surviving_events_across_expiry_gap(store):
    store.create(Definition.create("short", retention="1s", now=NOW))
    store.create(Definition.create("long", now=NOW))
    start = store.head()
    earlier = store.publish("long", "first", now=NOW)
    store.publish("short", "expires in the middle", now=NOW)
    latest = store.publish("long", "third", now=NOW)
    later = NOW + timedelta(seconds=2)
    store.tick(later)

    first = store.read(start, count=1, now=later)
    assert [event.event_id for _, event in first.entries] == [earlier.event_id]
    assert first.more
    second = store.read(first.cursor, count=1, now=later)
    assert second.truncated
    assert [event.event_id for _, event in second.entries] == [latest.event_id]
    assert not second.more


@pytest.fixture
def producer(store):
    return store.create(
        Definition.create(
            "releases", type="catalog", config={"source": "fastmcp"}, now=NOW
        )
    )


def test_record_rolls_back_events_and_position_if_batch_targets_wrong_feed(
    store, producer
):
    valid = FeedEvent(feed=producer.name, type="released", payload={"version": "1"})
    wrong = FeedEvent(feed="another", type="released", payload={"version": "2"})

    with pytest.raises(ValueError):
        store.record(
            producer,
            {"valid": valid, "wrong-feed": wrong},
            previous=None,
            position="batch-1",
            now=NOW,
        )

    assert store.position(producer) is None
    assert not store.history(producer.name, now=NOW).events


def test_record_deduplicates_upstream_keys_while_advancing_position(store, producer):
    event = FeedEvent(feed=producer.name, type="released", payload={"version": "1"})
    newer = FeedEvent(feed=producer.name, type="released", payload={"version": "2"})
    assert store.record(
        producer, {"1": event}, previous=None, position="batch-1", now=NOW
    )

    assert store.record(
        producer,
        {"1": event, "2": newer},
        previous="batch-1",
        position="batch-2",
        now=NOW,
    )

    assert store.position(producer) == "batch-2"
    assert [item.data for item in store.history(producer.name, now=NOW).events] == [
        event,
        newer,
    ]


def test_record_with_stale_position_creates_no_events(store, producer):
    assert store.record(producer, {}, previous=None, position="batch-1", now=NOW)
    event = FeedEvent(feed=producer.name, type="released", payload={"version": "1"})

    assert not store.record(
        producer, {"1": event}, previous=None, position="late-batch", now=NOW
    )

    assert store.position(producer) == "batch-1"
    assert not store.history(producer.name, now=NOW).events


@pytest.mark.parametrize("change", ["pause", "delete"])
def test_record_from_producer_that_is_no_longer_active_is_rejected(
    store, producer, change
):
    if change == "pause":
        store.replace(producer, producer.update(paused=True, now=NOW))
    else:
        assert store.delete(producer.name)
    event = FeedEvent(feed=producer.name, type="released", payload={"version": "1"})
    cursor = store.head()

    assert not store.record(
        producer, {"1": event}, previous=None, position="batch-1", now=NOW
    )

    assert not store.read(cursor, count=10, now=NOW).entries


def test_legacy_migration_preserves_clocks_with_conflicting_and_invalid_names(tmp_path):
    path = tmp_path / "legacy.db"
    legacy = SQLiteBook(path)
    legacy.create(Schedule.create("alarm", "in 1m", note="first", now=NOW))
    legacy.create(Schedule.create("alarm", "in 2m", note="second", now=NOW))
    legacy.create(Schedule.create("! invalid slug", "in 3m", note="third", now=NOW))
    store = SQLiteStore(path)

    store.install([])
    original = store.list_feeds()
    reopened = SQLiteStore(path)
    reopened.install([])

    assert {feed.name for feed in original} == {
        feed.name for feed in reopened.list_feeds()
    }
    assert len(original) == 3
    assert len({feed.name for feed in original}) == 3
    clocks = [feed.clock for feed in original if feed.clock is not None]
    assert {clock.note for clock in clocks} == {"first", "second", "third"}
    assert {clock.next_at for clock in clocks} == {
        NOW + timedelta(minutes=minute) for minute in (1, 2, 3)
    }


def test_tick_quarantines_malformed_clock_and_still_fires_valid_clock(tmp_path):
    path = tmp_path / "broker.db"
    store = SQLiteStore(path)
    for name in ("corrupt", "valid"):
        store.create(
            Definition.create(
                name, type="clock", config={"when": "in 1m"}, inbox=True, now=NOW
            )
        )
    # Introduce disk corruption at the storage boundary, outside valid model inputs.
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("UPDATE feeds SET body=? WHERE name=?", ("invalid JSON", "corrupt"))
    due = NOW + timedelta(minutes=1)

    assert store.tick(due) == (1, None)
    assert store.tick(due) == (0, None)
    assert [feed.name for feed in store.list_feeds()] == ["valid"]
    assert len(store.history("valid", now=due).events) == 1
    with pytest.raises(ValueError):
        store.get("corrupt")


def test_log_head_survives_deleting_the_last_event_and_reopening(tmp_path):
    path = tmp_path / "broker.db"
    store = SQLiteStore(path)
    store.create(Definition.create("inbox", inbox=True, now=NOW))
    past = store.publish("inbox", "will be deleted", now=NOW)
    cursor = store.head()
    assert store.delete_event("inbox", past.event_id)

    reopened = SQLiteStore(path)
    assert reopened.head() == cursor
    current = reopened.publish("inbox", "after reopen", now=NOW)
    page = reopened.read(cursor, count=1, now=NOW)
    assert not page.truncated
    assert [event.event_id for _, event in page.entries] == [current.event_id]


def test_aggregate_pause_skips_events_without_backfilling_after_resume(store):
    store.create(Definition.create("origin", now=NOW))
    active = store.create(
        Definition.create(
            "combined", type="aggregate", config={"sources": ["origin"]}, now=NOW
        )
    )
    store.publish("origin", "before pause", now=NOW)
    paused = store.replace(active, active.update(paused=True, now=NOW))

    store.publish("origin", "during pause", now=NOW)
    store.replace(paused, paused.update(paused=False, now=NOW))
    store.publish("origin", "after resume", now=NOW)

    assert [
        event.data.payload["message"]
        for event in store.history("combined", now=NOW).events
    ] == ["before pause", "after resume"]


def test_aggregate_reconfiguration_changes_future_routing_only(store):
    for name in ("first", "second"):
        store.create(Definition.create(name, now=NOW))
    previous = store.create(
        Definition.create(
            "combined", type="aggregate", config={"sources": ["first"]}, now=NOW
        )
    )
    store.publish("first", "original input", now=NOW)
    store.publish("second", "older input on future source", now=NOW)

    store.replace(previous, previous.update(config={"sources": ["second"]}, now=NOW))
    store.publish("first", "old source after update", now=NOW)
    store.publish("second", "new source after update", now=NOW)

    events = store.history("combined", now=NOW).events
    assert [(event.data.source, event.data.payload["message"]) for event in events] == [
        ("first", "original input"),
        ("second", "new source after update"),
    ]


def test_poll_started_before_pause_and_resume_is_stale(store, producer):
    previous = store.position(producer)
    paused = store.replace(producer, producer.update(paused=True, now=NOW))
    resumed = store.replace(paused, paused.update(paused=False, now=NOW))
    event = FeedEvent(feed=producer.name, type="released", payload={"version": "1"})

    assert resumed.config == producer.config
    assert store.position(resumed) == previous
    assert not store.record(
        producer, {"1": event}, previous=previous, position="late-batch", now=NOW
    )
    assert store.position(resumed) == previous
    assert not store.history(resumed.name, now=NOW).events


def test_replayed_expired_upstream_event_does_not_duplicate_retained_inbox_copy(
    store, producer
):
    brief = store.replace(producer, producer.update(retention="1s", now=NOW))
    store.create(
        Definition.create(
            "inbox",
            type="aggregate",
            config={"sources": [brief.name]},
            inbox=True,
            now=NOW,
        )
    )
    event = FeedEvent(feed=brief.name, type="released", payload={"version": "1"})
    assert store.record(brief, {"1": event}, previous=None, position="batch-1", now=NOW)
    [original_copy] = store.history("inbox", now=NOW).events
    later = NOW + timedelta(seconds=2)
    store.tick(later)
    assert not store.history(brief.name, now=later).events

    assert store.record(
        brief, {"1": event}, previous="batch-1", position="batch-2", now=later
    )
    assert store.position(brief) == "batch-2"
    assert store.history("inbox", now=later).events == [original_copy]


def test_changed_catalog_source_resets_position_and_can_reuse_upstream_key(
    store, producer
):
    old_event = FeedEvent(feed=producer.name, type="released", payload={"version": "1"})
    assert store.record(
        producer, {"shared-key": old_event}, previous=None, position="old", now=NOW
    )
    switched = store.replace(
        producer,
        producer.update(config={"source": "earthquakes/4.5"}, now=NOW),
    )
    new_event = FeedEvent(feed=producer.name, type="earthquake", payload={"id": "2"})

    assert store.position(switched) is None
    assert store.record(
        switched, {"shared-key": new_event}, previous=None, position="new", now=NOW
    )

    assert store.position(switched) == "new"
    events = store.history(switched.name, now=NOW).events
    assert [event.data for event in events] == [old_event, new_event]
    assert len({event.event_id for event in events}) == 2


async def test_failed_mixed_attachment_rolls_back_feeds_and_does_not_bind_objects(
    store,
):
    existing = store.create(Definition.create("existing", now=NOW))
    fresh = Feed("fresh")
    clock = Clock("new-clock", when="in 1h")
    incompatible = Feed(existing.name, inbox=True)

    with pytest.raises(ValueError, match="conflicts with a saved feed"):
        Croncierge(store=store, feeds=[fresh, clock, incompatible])

    assert store.list_feeds() == [existing]
    for declaration in (fresh, clock, incompatible):
        with pytest.raises(RuntimeError, match="Attach this feed"):
            await declaration.get()


async def test_invalid_aggregate_attachment_rolls_back_mixed_batch(store):
    topic = Feed("news")
    invalid = Feed("aggregate", sources=[topic, "unknown"])

    with pytest.raises(ValueError, match="unknown"):
        Croncierge(store=store, feeds=[topic, invalid])

    assert not store.list_feeds()
    with pytest.raises(RuntimeError, match="Attach this feed"):
        await invalid.get()


def test_duplicate_declaration_names_leave_saved_config_unmodified(store):
    saved = store.create(Definition.create("news", inbox=True, now=NOW))

    with pytest.raises(ValueError, match="Duplicate feed name"):
        Croncierge(store=store, feeds=[Feed("news", inbox=True), Feed("news")])

    assert store.list_feeds() == [saved]


async def test_paused_clock_retains_identity_and_deadline_on_reattachment(tmp_path):
    path = tmp_path / "broker.db"
    store = SQLiteStore(path)
    initial = Clock("alarm", when="in 1h")
    Croncierge(store=store, feeds=[initial])
    await initial.pause()
    paused = store.get("alarm")
    clock = paused.clock
    assert clock is not None

    reopened = SQLiteStore(path)
    reattached = Clock("alarm", when="in 3h")
    Croncierge(store=reopened, feeds=[reattached])
    assert reopened.get("alarm") == paused
    assert (await reattached.get()).status == "paused"
    assert reopened.tick(clock.next_at) == (0, None)
    assert not reopened.history("alarm", now=clock.next_at).events


async def test_reattached_aggregate_retains_user_updated_routing(tmp_path):
    path = tmp_path / "broker.db"

    def declarations():
        left, right = Feed("left"), Feed("right")
        combined = Feed("combined", sources=[left], inbox=True)
        # Attachment accepts declaration order independent of route order.
        return combined, left, right

    combined, left, right = declarations()
    Croncierge(path, feeds=[combined, left, right])
    await left.publish("before routing change")
    await combined.update(config={"sources": ["right"]})

    combined, left, right = declarations()
    Croncierge(path, feeds=[combined, left, right])
    await left.publish("wrong destination")
    await right.publish("after reattachment")

    page = await combined.list_events()
    assert [
        (event.data.source, event.data.payload["message"]) for event in page.events
    ] == [("left", "before routing change"), ("right", "after reattachment")]


async def test_declared_one_shot_does_not_rearm_after_its_history_expires(tmp_path):
    path = tmp_path / "broker.db"
    store = SQLiteStore(path)
    original = Clock("alarm", when="in 1m", retention="10s")
    Croncierge(store=store, feeds=[original])
    due = (await original.get()).next_at
    assert due is not None
    assert store.tick(due)[0] == 1
    assert len(store.history("alarm", now=due).events) == 1
    completed_id = store.get("alarm").id

    after_expiry = due + timedelta(seconds=11)
    assert store.tick(after_expiry)[0] == 0

    reopened = SQLiteStore(path)
    redeclared = Clock("alarm", when="in 1m", retention="10s")
    server = Croncierge(store=reopened, feeds=[redeclared])
    details = await redeclared.get()
    assert details.status == "completed"
    assert details.completed_at == due
    assert reopened.get("alarm").id == completed_id
    assert not reopened.history("alarm", now=after_expiry).events
    assert reopened.tick(after_expiry + timedelta(minutes=2))[0] == 0

    assert await redeclared.delete()
    recreated = server.add_feed(Clock("alarm", when="in 1m", retention="10s"))
    assert (await recreated.get()).status == "active"
    assert reopened.get("alarm").id != completed_id


@pytest.mark.parametrize("handle_kind", ["attached", "retrieved"])
async def test_aggregate_rejects_stale_source_handles(store, handle_kind):
    original = Feed("source")
    server = Croncierge(store=store, feeds=[original])
    stale = original if handle_kind == "attached" else await server.get_feed("source")
    assert await original.delete()
    await server.create_feed("source")

    with pytest.raises(ValueError, match="replaced"):
        server.add_feed(Feed("combined", sources=[stale], inbox=True))

    assert [feed.name for feed in store.list_feeds()] == ["source"]


async def test_aggregate_string_reference_can_target_current_feed_with_reused_name(
    store,
):
    original = Feed("source")
    server = Croncierge(store=store, feeds=[original])
    assert await original.delete()
    replacement = await server.create_feed("source")
    aggregate = server.add_feed(Feed("combined", sources=["source"], inbox=True))

    await replacement.publish("from the replacement")

    [event] = (await aggregate.list_events()).events
    assert event.data.source == "source"
    assert event.data.payload["message"] == "from the replacement"
