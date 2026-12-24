"""Exercise the relay over real loopback FastMCP streamable HTTP."""

import asyncio
import json
import logging
from contextlib import AsyncExitStack, aclosing, asynccontextmanager
from datetime import UTC, datetime
from typing import cast

import pytest
from fastmcp import Client, FastMCP
from fastmcp_events import (
    EventOccurrence,
    EventsClientExtension,
    EventsExtension,
    poll_events_mcp,
    subscribe_events,
)
from support import serve

from croncierge import (
    FEED_EVENT,
    MESSAGE_EVENT,
    MCPFeed,
    Message,
    SQLiteStore,
    create_server,
)

FORWARDED = "io.croncierge/forwarded"
SOURCE = "review-relay"
INCOMING = {"topic": "incoming"}
OUTGOING = {"feeds": [SOURCE]}


def client(url):
    return Client(url, extensions=[EventsClientExtension()])


class ReviewRelay(MCPFeed):
    def transform(self, event: EventOccurrence) -> Message | None:
        assert event.data["context"]["branch"] != "must-not-forward"
        if event.data["context"].get("ready") is not True:
            return None
        return Message(
            topic="reviews",
            message="Ready for review",
            context={"branch": event.data["context"]["branch"]},
        )


class Upstream:
    def __init__(self):
        self.events = EventsExtension()
        self.events.event(MESSAGE_EVENT)(Message)
        server = FastMCP("Upstream")
        server.add_extension(self.events)
        self.app = server.http_app()
        self.methods: list[str] = []
        self.active: asyncio.Queue[tuple[str | None, str]] = asyncio.Queue()
        self.connections = 0

    @asynccontextmanager
    async def online(self):
        async def app(scope, receive, send):
            await self.trace(scope, receive, send)

        async with serve(app) as (origin, _):
            self.url = origin + "/mcp"
            yield self

    def connect(self):
        self.connections += 1
        return client(self.url)

    def relay(self):
        return ReviewRelay(
            SOURCE, client=self.connect, event=MESSAGE_EVENT, arguments=INCOMING
        )

    async def trace(self, scope, receive, send):
        request = bytearray()
        streamed_from = None
        is_stream = False

        async def read():
            nonlocal streamed_from, is_stream
            frame = await receive()
            if scope["type"] == "http" and frame["type"] == "http.request":
                request.extend(frame.get("body", b""))
                if request and not frame.get("more_body"):
                    rpc = json.loads(request)
                    method = rpc.get("method", "")
                    self.methods.append(method)
                    is_stream = method == "events/stream"
                    if is_stream:
                        streamed_from = rpc["params"].get("cursor")
            return frame

        async def write(frame):
            await send(frame)
            if is_stream and frame["type"] == "http.response.body":
                for line in frame.get("body", b"").splitlines():
                    if b"notifications/events/active" in line and line.startswith(
                        b"data:"
                    ):
                        active = json.loads(line.removeprefix(b"data:"))
                        self.active.put_nowait(
                            (streamed_from, active["params"]["cursor"])
                        )

        await self.app(scope, read, write)

    async def emit(self, event_id, *, ready=True, forwarded=False, branch="fix/review"):
        await self.events.emit(
            Message(
                topic=INCOMING["topic"],
                message="Upstream private text",
                context={"ready": ready, "branch": branch, "private": "source-only"},
            ),
            event_id=event_id,
            meta={FORWARDED: True, "private": "source-only"}
            if forwarded
            else {"private": "source-only"},
        )


def checkpoint(store):
    return store.position(store.get(SOURCE))


async def wait_checkpoint(store, *, old=None):
    while (position := checkpoint(store)) is None or position == old:
        await asyncio.sleep(0.01)
    return position


async def listen(host, event, arguments, stack, tasks):
    subscription = subscribe_events(host, event, arguments, delivery="push")
    stream = await stack.enter_async_context(aclosing(aiter(subscription)))
    incoming = tasks.create_task(anext(stream))
    while subscription.cursor is None:
        if incoming.done():
            raise AssertionError("Push stream ended before becoming ready")
        await asyncio.sleep(0.01)
    return incoming, subscription.cursor


async def test_mcp_feed_projects_upstream_push_to_two_local_clients(tmp_path):
    upstream = Upstream()
    path = tmp_path / "downstream.db"
    async with asyncio.timeout(12), upstream.online():
        await upstream.emit("historical-private-id", branch="old")
        downstream = create_server(path, feeds=[upstream.relay()])
        async with (
            serve(downstream.http_app()) as (origin, _),
            client(origin + "/mcp") as first,
            client(origin + "/mcp") as second,
            AsyncExitStack() as stack,
            asyncio.TaskGroup() as tasks,
        ):
            requested, _ = await upstream.active.get()
            assert requested is None
            left, cursor = await listen(first, FEED_EVENT, OUTGOING, stack, tasks)
            right, _ = await listen(second, FEED_EVENT, OUTGOING, stack, tasks)

            await upstream.emit("omitted-private-id", ready=False)
            await upstream.emit(
                "loop-private-id", forwarded=True, branch="must-not-forward"
            )
            await upstream.emit("selected-private-id")
            first_event, second_event = await left, await right
            assert first_event.event_id == second_event.event_id
            assert first_event.event_id
            assert "selected-private-id" not in first_event.event_id
            assert (
                first_event.data
                == second_event.data
                == {
                    "feed": SOURCE,
                    "type": SOURCE,
                    "payload": {
                        "topic": "reviews",
                        "message": "Ready for review",
                        "context": {"branch": "fix/review"},
                    },
                }
            )
            assert first_event.meta is not None
            assert first_event.meta[FORWARDED] is True
            assert "private" not in first_event.meta
            [polled] = (
                await poll_events_mcp(first, FEED_EVENT, OUTGOING, cursor=cursor)
            ).events
            assert polled.event_id == first_event.event_id
            assert upstream.connections == 1
            assert upstream.methods.count("events/stream") == 1
            assert "events/poll" not in upstream.methods

            alarm, _ = await listen(
                first, FEED_EVENT, {"types": ["clock.fired"]}, stack, tasks
            )
            await second.call_tool(
                "create_feed",
                {"name": "review-clock", "type": "clock", "config": {"when": "in 1s"}},
            )
            assert (await alarm).data["feed"] == "review-clock"


async def test_mcp_feed_resumes_from_sqlite_with_durable_replay_and_retry_dedup(
    tmp_path,
):
    upstream = Upstream()
    path = tmp_path / "downstream.db"
    first_store = SQLiteStore(path)

    async with asyncio.timeout(12), upstream.online():
        async with (
            serve(
                create_server(store=first_store, feeds=[upstream.relay()]).http_app()
            ) as (origin, _),
            client(origin + "/mcp") as host,
            AsyncExitStack() as stack,
            asyncio.TaskGroup() as tasks,
        ):
            requested, active = await upstream.active.get()
            assert requested is None
            await upstream.emit("filtered-before-first", ready=False)
            after_skip = await wait_checkpoint(first_store)
            assert after_skip != active
            incoming, downstream_cursor = await listen(
                host, FEED_EVENT, OUTGOING, stack, tasks
            )
            await upstream.emit("committed-private-id", branch="already-seen")
            original = await incoming
            committed = await wait_checkpoint(first_store, old=after_skip)
            [durable] = first_store.history(SOURCE, now=datetime.now(UTC)).events
            assert durable.event_id == original.event_id

        # Upstream stays online while the downstream process is stopped.
        await upstream.emit("offline-private-id", branch="during-downtime")
        await upstream.emit("offline-private-id-two", branch="also-during-downtime")
        reopened = SQLiteStore(path)
        restarted = create_server(store=reopened, feeds=[upstream.relay()])
        async with (
            serve(restarted.http_app()) as (origin, _),
            client(origin + "/mcp") as host,
        ):
            requested, _ = await upstream.active.get()
            assert requested == committed
            while len(reopened.history(SOURCE, now=datetime.now(UTC)).events) < 3:
                await asyncio.sleep(0.01)
            resumed = checkpoint(reopened)
            assert resumed != committed
            replay = await poll_events_mcp(
                host, FEED_EVENT, OUTGOING, cursor=downstream_cursor
            )
            assert not replay.truncated
            assert [
                event.data["payload"]["context"]["branch"] for event in replay.events
            ] == [
                "already-seen",
                "during-downtime",
                "also-during-downtime",
            ]
            assert replay.events[0].event_id == original.event_id

            await upstream.emit("committed-private-id", branch="already-seen")
            await wait_checkpoint(reopened, old=resumed)
            assert not (
                await poll_events_mcp(host, FEED_EVENT, OUTGOING, cursor=replay.cursor)
            ).events
            assert upstream.connections == 2
            assert upstream.methods.count("events/stream") == 2
            assert "events/poll" not in upstream.methods


@pytest.mark.parametrize(
    ("raises", "diagnostic"),
    [(False, "Invalid event in feed"), (True, "transform failed (RuntimeError)")],
)
async def test_bad_relay_transform_does_not_emit_or_advance_checkpoint(
    tmp_path, caplog, raises, diagnostic
):
    sensitive = "upstream-detail-that-must-stay-private"

    class BrokenRelay(ReviewRelay):
        def transform(self, event: EventOccurrence) -> Message | None:
            if event.data["context"]["branch"] == sensitive:
                if raises:
                    raise RuntimeError(event.data["context"]["branch"])
                return cast(Message, event.data)
            return super().transform(event)

    upstream = Upstream()
    path = tmp_path / "downstream.db"
    store = SQLiteStore(path)
    with caplog.at_level(logging.WARNING):
        async with asyncio.timeout(12), upstream.online():
            relay = BrokenRelay(
                SOURCE, client=upstream.connect, event=MESSAGE_EVENT, arguments=INCOMING
            )
            async with (
                serve(create_server(store=store, feeds=[relay]).http_app()) as (
                    origin,
                    _,
                ),
                client(origin + "/mcp") as host,
            ):
                await upstream.active.get()
                subscribe_cursor = (
                    await poll_events_mcp(host, FEED_EVENT, OUTGOING)
                ).cursor
                await upstream.emit("ignored", ready=False)
                committed = await wait_checkpoint(store)
                await upstream.emit("bad-result", branch=sensitive)

                resumed, _ = await upstream.active.get()
                assert resumed == checkpoint(store) == committed
                assert not (
                    await poll_events_mcp(
                        host, FEED_EVENT, OUTGOING, cursor=subscribe_cursor
                    )
                ).events
    assert diagnostic in caplog.text
    assert sensitive not in caplog.text


def test_mcp_feed_rejects_async_transform_at_construction():
    async def transform(self, event: EventOccurrence) -> Message | None:
        return None

    invalid = type("AsyncRelay", (MCPFeed,), {"transform": transform})
    with pytest.raises(TypeError, match="transform must be synchronous"):
        invalid(SOURCE, client=lambda: client(FastMCP("Unused")), event=MESSAGE_EVENT)
