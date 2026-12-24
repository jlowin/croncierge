"""Exercise independent feed reads and cursor recovery with real MCP clients."""

import asyncio
import sqlite3
from contextlib import AsyncExitStack, aclosing, closing
from datetime import UTC, datetime
from types import MappingProxyType

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import (
    EventsClientExtension,
    list_events,
    poll_events_mcp,
    subscribe_events,
)
from pydantic import BaseModel

from croncierge import (
    FEED_EVENT,
    Batch,
    Croncierge,
    Feed,
    Message,
    NamedEvent,
    SQLiteStore,
    create_server,
    feed,
)

REVIEWS = {"feeds": ["reviews"]}
MESSAGES = {"feeds": ["reviews", "review-requests"]}
ALARMS = {"types": ["clock.fired"]}


class Upstream:
    """Let a test observe each poll and release its response independently."""

    def __init__(self):
        self.requests: asyncio.Queue[str | None] = asyncio.Queue()
        self.responses: asyncio.Queue[Batch | None] = asyncio.Queue()

    async def poll(self, cursor: str | None) -> Batch | None:
        self.requests.put_nowait(cursor)
        return await self.responses.get()

    def reply(self, batch: Batch | None) -> None:
        self.responses.put_nowait(batch)


def client(server):
    return Client(server, extensions=[EventsClientExtension()])


async def next_push(client, event, arguments, stack, tasks):
    subscription = subscribe_events(client, event, arguments, delivery="push")
    stream = await stack.enter_async_context(aclosing(aiter(subscription)))
    incoming = tasks.create_task(anext(stream))
    while subscription.cursor is None:
        if incoming.done():
            raise AssertionError("Push stream completed without becoming ready")
        await asyncio.sleep(0.01)
    return incoming, subscription.cursor


async def test_feed_read_checks_once_per_call_without_server():
    message = Message(topic="reviews", message="Ready")
    cursors = []

    @feed("reviews", every=60)
    async def reviews(cursor: str | None) -> Batch:
        cursors.append(cursor)
        return Batch(cursor="next", events={"review-1": message})

    batch = await reviews.read(None)
    assert batch is not None
    assert batch.cursor == "next"
    assert batch.events == {"review-1": message}
    assert cursors == [None]

    assert await reviews.read(batch.cursor) is None
    assert cursors == [None, "next"]


async def test_feed_read_rejects_empty_new_cursor():
    @feed("reviews", every=60)
    async def reviews(cursor: str | None) -> Batch:
        return Batch(cursor="")

    with pytest.raises(ValueError, match="nonempty string cursor"):
        await reviews.read("previous")


async def test_one_poller_fans_out_to_two_clients_with_direct_messages(tmp_path):
    upstream = Upstream()

    @feed("reviews", every=0.05)
    async def reviews(cursor: str | None) -> Batch | None:
        return await upstream.poll(cursor)

    server = create_server(tmp_path / "agenda.db", feeds=[reviews], catalog=False)
    async with (
        asyncio.timeout(10),
        client(server) as first,
        AsyncExitStack() as stack,
        asyncio.TaskGroup() as tasks,
    ):
        # The feed starts while connected, before either client asks for any events.
        assert await upstream.requests.get() is None
        async with client(server) as second:
            await second.call_tool("create_feed", {"name": "review-requests"})
            direct, first_cursor = await next_push(
                first, FEED_EVENT, MESSAGES, stack, tasks
            )
            second_cursor = (await poll_events_mcp(second, FEED_EVENT, MESSAGES)).cursor
            direct_result = await second.call_tool(
                "publish", {"feed": "review-requests", "message": "Review requested"}
            )
            assert (await direct).event_id == direct_result.structured_content[
                "event_id"
            ]
            feed_event, _ = await next_push(first, FEED_EVENT, REVIEWS, stack, tasks)
            assert upstream.requests.empty()

            upstream.reply(
                Batch(
                    cursor="next",
                    events={"item-1": Message(topic="reviews", message="Ready")},
                )
            )
            assert await upstream.requests.get() == "next"
            produced = await feed_event
            assert produced.event_id
            assert "item-1" not in produced.event_id
            assert upstream.requests.empty()
            for host, cursor in ((first, first_cursor), (second, second_cursor)):
                batch = await poll_events_mcp(host, FEED_EVENT, MESSAGES, cursor=cursor)
                assert [event.event_id for event in batch.events] == [
                    direct_result.structured_content["event_id"],
                    produced.event_id,
                ]
                assert batch.events[-1].data == {
                    "feed": "reviews",
                    "type": "reviews",
                    "payload": {"topic": "reviews", "message": "Ready", "context": {}},
                }


async def test_baseline_cursor_survives_restart_and_none_keeps_it(tmp_path):
    upstream = Upstream()

    @feed("reviews", every=0.05)
    async def reviews(cursor: str | None) -> Batch | None:
        return await upstream.poll(cursor)

    path = tmp_path / "agenda.db"
    async with asyncio.timeout(10):
        async with client(create_server(path, feeds=[reviews])) as first:
            assert await upstream.requests.get() is None
            initial = (await poll_events_mcp(first, FEED_EVENT, REVIEWS)).cursor
            upstream.reply(Batch(cursor="initial"))
            assert await upstream.requests.get() == "initial"
            upstream.reply(None)
            assert await upstream.requests.get() == "initial"
            assert not (
                await poll_events_mcp(first, FEED_EVENT, REVIEWS, cursor=initial)
            ).events

            latest = Batch(
                cursor="processed",
                events={"original": Message(topic="reviews", message="Ready")},
            )
            upstream.reply(latest)
            assert await upstream.requests.get() == "processed"
            upstream.reply(latest)
            assert await upstream.requests.get() == "processed"
            [original] = (
                await poll_events_mcp(first, FEED_EVENT, REVIEWS, cursor=initial)
            ).events
            assert original.event_id

        async with client(create_server(path, feeds=[reviews])) as restarted:
            assert await upstream.requests.get() == "processed"
            resumed = await poll_events_mcp(
                restarted, FEED_EVENT, REVIEWS, cursor=initial
            )
            assert [event.event_id for event in resumed.events] == [original.event_id]
            assert not resumed.truncated

            # A replayed upstream key advances the checkpoint without appending.
            upstream.reply(Batch(cursor="overlap", events=latest.events))
            assert await upstream.requests.get() == "overlap"
            assert not (
                await poll_events_mcp(
                    restarted, FEED_EVENT, REVIEWS, cursor=resumed.cursor
                )
            ).events


async def test_failed_batch_rolls_back_without_stalling_clock(tmp_path):
    upstream = Upstream()

    @feed("reviews", every=0.05)
    async def reviews(cursor: str | None) -> Batch | None:
        return await upstream.poll(cursor)

    path = tmp_path / "agenda.db"
    store = SQLiteStore(path)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("""
            CREATE TRIGGER fail_second_review BEFORE INSERT ON entries
            WHEN NEW.feed='reviews' AND NEW.body LIKE '%Second review%'
            BEGIN
                SELECT RAISE(ABORT, 'temporary event sink failure');
            END
        """)
    server = create_server(store=store, feeds=[reviews], catalog=False)
    async with (
        asyncio.timeout(12),
        client(server) as host,
        AsyncExitStack() as stack,
        asyncio.TaskGroup() as tasks,
    ):
        assert await upstream.requests.get() is None
        upstream.reply(Batch(cursor="previous"))
        assert await upstream.requests.get() == "previous"
        initial_cursor = (await poll_events_mcp(host, FEED_EVENT, REVIEWS)).cursor
        batch = Batch(
            cursor="committed",
            events={
                "first": Message(topic="reviews", message="First review"),
                "second": Message(topic="reviews", message="Second review"),
            },
        )
        upstream.reply(batch)
        assert await upstream.requests.get() == "previous"
        assert store.position(store.get("reviews")) == "previous"
        assert not store.history("reviews", now=datetime.now(UTC)).events

        alarm, _ = await next_push(host, FEED_EVENT, ALARMS, stack, tasks)
        await host.call_tool(
            "create_feed",
            {"name": "review-clock", "type": "clock", "config": {"when": "in 1s"}},
        )
        assert (await alarm).data["feed"] == "review-clock"

        with closing(sqlite3.connect(path)) as db, db:
            db.execute("DROP TRIGGER fail_second_review")
        upstream.reply(batch)
        assert await upstream.requests.get() == "committed"
        delivered = await poll_events_mcp(
            host, FEED_EVENT, REVIEWS, cursor=initial_cursor
        )
        assert [event.data["payload"]["message"] for event in delivered.events] == [
            "First review",
            "Second review",
        ]


class Change(BaseModel):
    component: str
    revision: int


async def test_custom_feed_declares_payload_schema_and_delivers_by_type(tmp_path):
    upstream = Upstream()

    @feed("component.changed", every=0.05, model=Change)
    async def changes(cursor: str | None) -> Batch | None:
        return await upstream.poll(cursor)

    server = create_server(tmp_path / "agenda.db", feeds=[changes])
    async with (
        asyncio.timeout(10),
        client(server) as host,
        AsyncExitStack() as stack,
        asyncio.TaskGroup() as tasks,
    ):
        assert await upstream.requests.get() is None
        assert [event.name for event in await list_events(host)] == [FEED_EVENT]
        result = (
            await host.call_tool("get_feed", {"name": "component.changed"})
        ).structured_content
        assert result is not None
        schema = result["events"]["component.changed"]
        assert set(schema["required"]) == {"component", "revision"}
        assert schema["properties"]["component"]["type"] == "string"

        incoming, _ = await next_push(
            host, FEED_EVENT, {"types": ["component.changed"]}, stack, tasks
        )
        upstream.reply(
            Batch(
                cursor="next",
                events={
                    "Timer": Change(component="timer", revision=3),
                },
            )
        )
        received = await incoming
        assert received.name == FEED_EVENT
        assert received.data == {
            "feed": "component.changed",
            "type": "component.changed",
            "payload": {"component": "timer", "revision": 3},
        }


async def test_declared_event_filters_by_type_and_kind(tmp_path):
    class ClassifiedChange(Change):
        kind: str

    upstream = Upstream()

    @feed(
        "components",
        every=0.05,
        events={"added": ClassifiedChange, "fixed": ClassifiedChange},
    )
    async def changes(cursor: str | None) -> Batch | None:
        return await upstream.poll(cursor)

    async with (
        asyncio.timeout(10),
        client(
            create_server(tmp_path / "agenda.db", feeds=[changes], catalog=False)
        ) as host,
    ):
        assert await upstream.requests.get() is None
        arguments = {"feeds": ["components"], "types": ["fixed"], "kinds": ["timer"]}
        cursor = (await poll_events_mcp(host, FEED_EVENT, arguments)).cursor
        upstream.reply(
            Batch(
                cursor="done",
                events={
                    "added": NamedEvent(
                        "added",
                        ClassifiedChange(
                            component="scheduler", revision=1, kind="timer"
                        ),
                    ),
                    "docs": NamedEvent(
                        "fixed",
                        ClassifiedChange(component="guide", revision=2, kind="docs"),
                    ),
                    "fixed": NamedEvent(
                        "fixed",
                        ClassifiedChange(
                            component="scheduler", revision=3, kind="timer"
                        ),
                    ),
                },
            )
        )
        assert await upstream.requests.get() == "done"
        [selected] = (
            await poll_events_mcp(host, FEED_EVENT, arguments, cursor=cursor)
        ).events
        assert selected.data == {
            "feed": "components",
            "type": "fixed",
            "payload": {"component": "scheduler", "revision": 3, "kind": "timer"},
        }


@pytest.mark.parametrize(
    "invalid",
    [
        {"item": Change(component="timer", revision=1)},
        {"": Message(topic="reviews", message="Ready")},
    ],
)
async def test_malformed_item_does_not_advance_cursor_or_emit(
    tmp_path, invalid: dict[str, BaseModel]
):
    upstream = Upstream()

    @feed("reviews", every=0.05)
    async def reviews(cursor: str | None) -> Batch | None:
        return await upstream.poll(cursor)

    async with (
        asyncio.timeout(10),
        client(create_server(tmp_path / "agenda.db", feeds=[reviews])) as host,
    ):
        assert await upstream.requests.get() is None
        cursor = (await poll_events_mcp(host, FEED_EVENT, REVIEWS)).cursor
        upstream.reply(
            Batch(
                cursor="bad",
                events={
                    "otherwise-valid": Message(topic="reviews", message="Ready"),
                    **invalid,
                },
            )
        )
        assert await upstream.requests.get() is None
        assert not (
            await poll_events_mcp(host, FEED_EVENT, REVIEWS, cursor=cursor)
        ).events


async def no_change(cursor: str | None) -> Batch | None:
    return None


@pytest.mark.parametrize("interval", [0, -1, True, float("inf"), float("nan")])
def test_feed_requires_positive_finite_interval(interval):
    with pytest.raises(ValueError):
        feed("reviews", every=interval)(no_change)


async def test_feed_names_do_not_register_additional_mcp_events(tmp_path):
    sources = [
        feed(name, every=60, model=Change)(no_change)
        for name in ("schedule.fired", "message.published")
    ]
    async with client(create_server(tmp_path / "agenda.db", feeds=sources)) as host:
        assert [event.name for event in await list_events(host)] == [FEED_EVENT]
        for source in sources:
            response = await host.call_tool("get_feed", {"name": source.name})
            assert response.structured_content is not None
            assert set(response.structured_content["events"]) == {source.name}


async def test_class_feed_instances_expose_shared_event_schemas(tmp_path):
    class Release(BaseModel):
        version: str

    class Issue(BaseModel):
        number: int

    class Repository(Feed):
        event_models = MappingProxyType(
            {"github.release": Release, "github.issue": Issue}
        )

        async def poll(self, cursor: str | None) -> Batch | None:
            return None

    fast = Repository("fast-repo", every=5)
    slow = Repository("slow-repo", every=60)

    async with client(
        create_server(tmp_path / "agenda.db", feeds=[fast, slow])
    ) as host:
        assert (fast.every, slow.every) == (5, 60)
        for source in (fast, slow):
            discovered = (
                await host.call_tool("get_feed", {"name": source.name})
            ).structured_content
            assert discovered is not None
            assert discovered["name"] == source.name
            assert set(discovered["events"]) == {"github.release", "github.issue"}
            assert discovered["events"]["github.release"]["required"] == ["version"]
            assert discovered["events"]["github.issue"]["required"] == ["number"]


def test_server_rejects_duplicate_source_names(tmp_path):
    first = feed("reviews", every=0.05)(no_change)
    duplicate = feed("reviews", every=1)(no_change)
    with pytest.raises(ValueError):
        create_server(tmp_path / "agenda.db", feeds=[first, duplicate])


async def test_adding_a_producer_while_serving_starts_its_poll_loop(tmp_path):
    upstream = Upstream()

    @feed("reviews", every=60, model=Change, publishable=True)
    async def reviews(cursor: str | None) -> Batch | None:
        return await upstream.poll(cursor)

    server = Croncierge(tmp_path / "broker.db", catalog=False)
    async with client(server) as host, asyncio.timeout(10):
        start = await poll_events_mcp(host, FEED_EVENT, REVIEWS)
        assert (await host.call_tool("list_feeds", {})).data == []
        assert server.add_feed(reviews) is reviews
        assert await upstream.requests.get() is None

        published = await reviews.publish("Requested by a reviewer")
        upstream.reply(
            Batch("next", {"release": Change(component="fastmcp", revision=2)})
        )
        subscription = subscribe_events(
            host, FEED_EVENT, REVIEWS, delivery="push", cursor=start.cursor
        )
        async with aclosing(aiter(subscription)) as stream:
            message, change = await anext(stream), await anext(stream)
        assert message.event_id == published.event_id
        assert message.data == {
            "feed": "reviews",
            "type": "message.published",
            "payload": {"message": "Requested by a reviewer", "context": {}},
        }
        assert change.data == {
            "feed": "reviews",
            "type": "reviews",
            "payload": {"component": "fastmcp", "revision": 2},
        }
        history = await reviews.list_events()
        assert [item.event_id for item in history.events] == [
            message.event_id,
            change.event_id,
        ]


@pytest.mark.parametrize("attach_to_other_server", [False, True])
async def test_aggregate_rejects_source_objects_from_outside_its_server(
    tmp_path,
    attach_to_other_server,
):
    source = Feed("source")
    server = Croncierge(tmp_path / "broker.db")
    if attach_to_other_server:
        other = Croncierge(tmp_path / "other.db", feeds=[source])
        assert (await other.get_feed("source")).name == "source"
    # An equal name on this server must not silently bind the foreign object.
    local = server.add_feed(Feed("source"))
    combined = Feed("combined", sources=[source])
    with pytest.raises(ValueError, match="Attach source 'source' to the same server"):
        server.add_feed(combined)
    assert [item.name for item in await server.list_feeds()] == [local.name]


async def test_operator_installed_producer_cannot_be_deleted_over_python_or_mcp(
    tmp_path,
):
    reviews = feed("reviews", every=60)(no_change)
    server = Croncierge(tmp_path / "broker.db", feeds=[reviews])
    async with client(server) as host:
        with pytest.raises(ValueError, match="Pause this feed"):
            await reviews.delete()
        with pytest.raises(ToolError, match="Pause this feed"):
            await host.call_tool("delete_feed", {"name": reviews.name})
        assert (await reviews.get()).status == "active"
        await reviews.pause()
        assert (await reviews.get()).status == "paused"


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"publishable": False}, "A topic needs to accept publications"),
        ({"events": {}}, "Declare at least one event"),
        ({"events": {"example.changed": str}}, "Each event needs a Pydantic model"),
        ({"every": 15}, "Implement poll"),
    ],
)
def test_plain_feed_rejects_incompatible_configuration(options, message):
    with pytest.raises((TypeError, ValueError), match=message):
        Feed("source", **options)


@pytest.mark.parametrize(
    ("declared_name", "payload_model", "error"),
    [("with a space", Change, ValueError), ("component.changed", str, TypeError)],
)
def test_class_feed_rejects_invalid_event_models_at_instantiation(
    declared_name, payload_model, error
):
    class InvalidFeed(Feed):
        event_models = MappingProxyType({declared_name: payload_model})

        async def poll(self, cursor: str | None) -> Batch | None:
            return None

    with pytest.raises(error):
        InvalidFeed("invalid")
