"""Exercise the public Python API and its shared MCP state."""

import asyncio
from contextlib import aclosing
from dataclasses import dataclass, field
from inspect import signature

import pytest
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp_events import EventsClientExtension, poll_events_mcp, subscribe_events
from pydantic import BaseModel

from croncierge import (
    FEED_EVENT,
    MESSAGE_EVENT,
    Batch,
    Clock,
    Croncierge,
    Feed,
    FeedEvent,
    FeedType,
    Inbox,
    NamedEvent,
    SQLiteStore,
)


async def test_python_can_manage_an_inbox_before_serving(tmp_path):
    server = Croncierge(store=SQLiteStore(tmp_path / "broker.db"))
    assert isinstance(server, FastMCP)

    topic = await server.create_feed("engineering", retention="1h")
    aggregate = await server.create_feed(
        "on-call", type="aggregate", inbox=True, config={"sources": ["engineering"]}
    )
    published = await server.publish("engineering", "The rollout has completed")
    inbox = await server.list_events("on-call")

    assert (await topic.get()).retention == "1h"
    assert (await aggregate.get()).inbox
    [event] = inbox.events
    assert event.data.feed == "on-call"
    assert event.data.source == "engineering"
    assert event.data.type == "message.published"
    assert event.data.payload == {"message": "The rollout has completed", "context": {}}
    assert event.event_id != published.event_id
    assert await server.delete_event("on-call", event.event_id)
    assert not await server.delete_event("on-call", event.event_id)
    assert (await server.list_events("on-call")).events == []
    assert (await server.list_events("engineering")).events == [published]


async def test_direct_publishes_and_mcp_tool_calls_share_one_broker(tmp_path):
    server = Croncierge(store=SQLiteStore(tmp_path / "broker.db"), catalog=False)
    await server.create_feed("engineering", retention="1h")
    async with Client(server) as client:
        response = await client.call_tool("get_feed", {"name": "engineering"})
        assert response.structured_content["retention"] == "1h"
        published = await server.publish("engineering", "From Python")
        history = await client.call_tool("list_events", {"feed": "engineering"})
        assert history.structured_content["events"] == [
            published.model_dump(mode="json")
        ]

        await client.call_tool("create_topic", {"name": "handoff", "inbox": True})
        response = await client.call_tool(
            "publish",
            {"feed": "handoff", "message": "From MCP", "context": {"ticket": 12}},
        )
        handoff = await server.get_feed("handoff")
        assert (await handoff.get()).inbox
        [event] = (await server.list_events("handoff")).events
        assert event.model_dump(mode="json") == response.structured_content
        assert await server.delete_event("handoff", event.event_id)
        history = await client.call_tool("list_events", {"feed": "handoff"})
        assert history.structured_content["events"] == []


async def test_python_created_clock_fires_as_native_mcp_event(tmp_path):
    server = Croncierge(store=SQLiteStore(tmp_path / "broker.db"), catalog=False)
    filters = {"feeds": ["rollout-review"], "types": ["clock.fired"]}
    async with (
        Client(server, extensions=[EventsClientExtension()]) as client,
        asyncio.timeout(10),
    ):
        initial = await poll_events_mcp(client, FEED_EVENT, filters)
        receipt = await server.create_feed(
            "rollout-review",
            type="clock",
            config={
                "when": "in 1s",
                "note": "Review the rollout",
                "context": {"ticket": 12},
            },
        )
        subscription = subscribe_events(
            client, FEED_EVENT, filters, delivery="push", cursor=initial.cursor
        )
        async with aclosing(aiter(subscription)) as stream:
            event = await anext(stream)

        assert event.name == FEED_EVENT
        assert event.data["feed"] == receipt.name
        assert event.data["type"] == "clock.fired"
        assert event.data["payload"]["note"] == "Review the rollout"
        assert event.data["payload"]["context"] == {"ticket": 12}
        [record] = (await server.list_events(receipt.name)).events
        assert record.event_id == event.event_id
        response = await client.call_tool("get_feed", {"name": receipt.name})
        assert response.structured_content["status"] == "completed"


async def test_attached_feed_objects_manage_an_inbox_before_serving(tmp_path):
    engineering = Feed("engineering", retention="1h")
    on_call = Feed("on-call", sources=[engineering], inbox=True)
    server = Croncierge(tmp_path / "broker.db", feeds=[engineering, on_call])
    extra = Feed("extra")
    assert server.add_feed(extra) is extra

    published = await engineering.publish("The rollout has completed")
    [event] = (await on_call.list_events()).events
    assert event.data.feed == "on-call"
    assert event.data.source == engineering.name
    assert event.data.payload == published.data.payload
    assert (await engineering.get()).retention == "1h"

    assert await on_call.delete_event(event.event_id)
    assert not await on_call.delete_event(event.event_id)
    assert (await on_call.list_events()).events == []
    assert (await engineering.list_events()).events == [published]


async def test_inbox_topic_can_reopen_as_a_feed_without_changing_mcp_contract(tmp_path):
    assert {"inbox", "retention"}.isdisjoint(signature(Inbox).parameters)
    path = tmp_path / "broker.db"
    reviews = Inbox("reviews")
    assert isinstance(reviews, Feed)
    server = Croncierge(path, feeds=[reviews])
    async with Client(server) as client:
        result = await client.call_tool("get_feed", {"name": "reviews"})
        details = result.structured_content
        assert details["type"] == "topic"
        assert details["inbox"] is True
        assert details["retention"] is None
        event = await reviews.publish("Ready for review")

    restored = Feed("reviews", inbox=True)
    reopened = Croncierge(path, feeds=[restored])
    async with Client(reopened):
        assert (await restored.list_events()).events == [event]
        assert await restored.delete_event(event.event_id)

    restored_inbox = Inbox("reviews")
    server = Croncierge(path, feeds=[restored_inbox])
    assert (await restored_inbox.list_events()).events == []
    published = await restored_inbox.publish("Next review")
    assert (await server.list_events("reviews")).events == [published]


async def test_configured_feeds_and_events_survive_restart_without_reseeding(tmp_path):
    path = tmp_path / "broker.db"
    engineering = Feed("engineering", retention="1h")
    on_call = Feed("on-call", sources=[engineering], inbox=True)
    first = Croncierge(path, feeds=[engineering, on_call])
    async with Client(first):
        previous = await engineering.publish("Before restart")
        [copy] = (await on_call.list_events()).events

    reopened = Croncierge(path)
    async with Client(reopened) as client:
        restored = await reopened.get_feed("engineering")
        assert (await restored.get()).retention == "1h"
        assert (await restored.list_events()).events == [previous]
        listing = await client.call_tool("list_events", {"feed": "on-call"})
        assert listing.structured_content["events"] == [copy.model_dump(mode="json")]

        next_event = await restored.publish("After restart")
        inbox = await reopened.get_feed("on-call")
        assert [event.data.payload for event in (await inbox.list_events()).events] == [
            previous.data.payload,
            next_event.data.payload,
        ]


async def test_feed_object_management_and_mcp_use_same_state(tmp_path):
    server = Croncierge(tmp_path / "broker.db")
    async with Client(server) as client:
        inbox = await server.create_feed("handoff", inbox=True)
        created = await inbox.publish("From Python")
        history = await client.call_tool("list_events", {"feed": "handoff"})
        assert history.structured_content["events"] == [created.model_dump(mode="json")]

        await inbox.pause()
        detail = await client.call_tool("get_feed", {"name": "handoff"})
        assert detail.structured_content["status"] == "paused"
        await inbox.resume()
        assert (await inbox.get()).status == "active"

        await client.call_tool("create_topic", {"name": "regular"})
        regular = await server.get_feed("regular")
        await regular.update(retention="2h")
        detail = await client.call_tool("get_feed", {"name": "regular"})
        assert detail.structured_content["retention"] == "2h"
        direct = (await regular.get()).model_dump(mode="json")
        assert detail.structured_content == {
            **direct,
            "now": detail.structured_content["now"],
        }
        assert set(detail.structured_content) == {
            "name",
            "type",
            "status",
            "inbox",
            "retention",
            "publishable",
            "next_at",
            "config",
            "now",
            "upcoming",
            "completed_at",
            "events",
            "subscription",
            "preview",
        }

        response = await client.call_tool(
            "publish", {"feed": "handoff", "message": "From MCP"}
        )
        _, received = (await inbox.list_events()).events
        assert received.model_dump(mode="json") == response.structured_content
        assert await inbox.delete_event(received.event_id)
        assert (await inbox.list_events()).events == [created]


async def test_attached_clock_can_be_snoozed_and_read_over_mcp(tmp_path):
    path = tmp_path / "broker.db"
    reminder = Clock("reminder", when="in 1h", note="Review the rollout")
    server = Croncierge(path, feeds=[reminder])
    async with Client(server) as client:
        original = await reminder.get()
        await reminder.snooze("in 2h")
        snoozed = await reminder.get()
        assert snoozed.next_at is not None and original.next_at is not None
        assert snoozed.next_at > original.next_at
        assert snoozed.config["note"] == "Review the rollout"
        response = await client.call_tool("get_feed", {"name": "reminder"})
        assert (
            response.structured_content["next_at"]
            == snoozed.model_dump(mode="json")["next_at"]
        )

    reopened = Croncierge(path, feeds=[reminder])
    async with Client(reopened) as client:
        response = await client.call_tool("get_feed", {"name": "reminder"})
        expected = snoozed.model_dump(mode="json")["next_at"]
        assert response.structured_content["next_at"] == expected
        restored = await reopened.get_feed("reminder")
        assert (await restored.get()).next_at == snoozed.next_at


async def test_unattached_feed_cannot_publish_or_read_history():
    engineering = Feed("engineering")
    with pytest.raises((RuntimeError, ValueError), match="attach|server"):
        await engineering.publish("Unroutable")
    with pytest.raises((RuntimeError, ValueError), match="attach|server"):
        await engineering.list_events()


async def test_feed_cannot_be_rebound_to_another_server(tmp_path):
    engineering = Feed("engineering")
    first = Croncierge(tmp_path / "first.db", feeds=[engineering])
    second = Croncierge(tmp_path / "second.db")
    async with Client(first), Client(second):
        with pytest.raises((RuntimeError, ValueError), match="attach|server"):
            second.add_feed(engineering)
        published = await engineering.publish("First server only")
        assert (await first.list_events("engineering")).events == [published]
        assert await second.list_feeds() == []


class Rollout(BaseModel):
    build: int


@dataclass(frozen=True)
class Rollouts(Feed):
    ready: asyncio.Event = field(default_factory=asyncio.Event, kw_only=True)

    async def poll(self, cursor: str | None) -> Batch | None:
        if cursor is not None:
            return None
        await self.ready.wait()
        return Batch(
            "build-61", {"61": NamedEvent("rollout.completed", Rollout(build=61))}
        )


async def test_publishable_python_producer_delivers_messages_and_named_events(tmp_path):
    rollouts = Rollouts(
        "rollouts", events={"rollout.completed": Rollout}, publishable=True
    )
    server = Croncierge(tmp_path / "broker.db", feeds=[rollouts], scheduler="local")
    filters = {"feeds": ["rollouts"]}
    async with (
        Client(server, extensions=[EventsClientExtension()]) as client,
        asyncio.timeout(10),
    ):
        initial = await poll_events_mcp(client, FEED_EVENT, filters)
        direct = await rollouts.publish("Manual annotation from Python")
        response = await client.call_tool(
            "publish", {"feed": "rollouts", "message": "Manual annotation from MCP"}
        )
        rollouts.ready.set()
        subscription = subscribe_events(
            client, FEED_EVENT, filters, delivery="push", cursor=initial.cursor
        )
        async with aclosing(aiter(subscription)) as stream:
            received = [await anext(stream) for _ in range(3)]

        details = await rollouts.get()
        assert details.publishable
        assert set(details.events) == {"message.published", "rollout.completed"}
        assert (
            details.events["rollout.completed"]["properties"]["build"]["type"]
            == "integer"
        )
        assert [(event.name, event.data["type"]) for event in received] == [
            (FEED_EVENT, "message.published"),
            (FEED_EVENT, "message.published"),
            (FEED_EVENT, "rollout.completed"),
        ]
        assert received[0].event_id == direct.event_id
        assert received[1].event_id == response.structured_content["event_id"]
        assert received[2].data == {
            "feed": "rollouts",
            "type": "rollout.completed",
            "payload": {"build": 61},
        }
        saved = await rollouts.list_events()
        assert [event.event_id for event in saved.events] == [
            event.event_id for event in received
        ]


async def test_publishing_is_disabled_by_default_for_python_producer(tmp_path):
    rollouts = Rollouts("rollouts", events={"rollout.completed": Rollout})
    server = Croncierge(tmp_path / "broker.db", feeds=[rollouts], scheduler="local")
    async with Client(server) as client:
        assert not (await rollouts.get()).publishable
        with pytest.raises(ValueError, match="publish|active"):
            await rollouts.publish("Rejected")
        with pytest.raises(ToolError):
            await client.call_tool(
                "publish", {"feed": "rollouts", "message": "Rejected"}
            )
        assert (await rollouts.list_events()).events == []


async def test_publishable_aggregate_accepts_messages_and_forwards_sources(tmp_path):
    engineering = Feed("engineering")
    on_call = Inbox("on-call", sources=[engineering], publishable=True)
    server = Croncierge(tmp_path / "broker.db", feeds=[engineering, on_call])
    async with Client(server) as client:
        await engineering.publish("From an upstream feed")
        direct = await client.call_tool(
            "publish", {"feed": "on-call", "message": "Direct to on-call"}
        )
        details = (
            await client.call_tool("get_feed", {"name": "on-call"})
        ).structured_content
        assert details["type"] == "aggregate"
        assert details["inbox"] is True
        assert details["retention"] is None
        assert details["publishable"] is True
        history = await on_call.list_events()
        [forwarded, published] = history.events
        assert forwarded.data.source == "engineering"
        assert published.data.source is None
        assert published.model_dump(mode="json") == direct.structured_content


@pytest.mark.parametrize("handle_kind", ["attached", "retrieved"])
@pytest.mark.parametrize(
    "operation", ["get", "list_events", "update", "publish", "delete", "delete_event"]
)
async def test_stale_feed_handle_cannot_act_on_same_name_replacement(
    tmp_path, handle_kind, operation
):
    attached = Feed("inbox", inbox=True)
    server = Croncierge(tmp_path / "broker.db", feeds=[attached], catalog=False)
    handle = attached if handle_kind == "attached" else await server.get_feed("inbox")
    assert await handle.delete()

    replacement = await server.create_feed("inbox", inbox=True)
    original = await replacement.publish("belongs to the replacement")

    if operation == "delete":
        assert await handle.delete() is False
    else:
        invocations = {
            "get": handle.get,
            "list_events": handle.list_events,
            "update": lambda: handle.update(paused=True),
            "publish": lambda: handle.publish("must not be published"),
            "delete_event": lambda: handle.delete_event(original.event_id),
        }
        with pytest.raises(ValueError, match="replaced"):
            await invocations[operation]()

    assert (await replacement.get()).status == "active"
    assert (await replacement.list_events()).events == [original]


class RolloutConfig(BaseModel):
    repository: str


class UpdatedRolloutConfig(BaseModel):
    project: str


def build_rollouts(config: RolloutConfig | UpdatedRolloutConfig) -> Feed:
    return Rollouts("rollouts")


def build_rollouts_for_new_repository(config: RolloutConfig) -> Feed:
    if config.repository == "org/repo":
        raise ValueError("The old repository is no longer configured.")
    return build_rollouts(config)


@pytest.mark.parametrize(
    ("change", "status"),
    [
        ("custom-removed", "unavailable"),
        ("custom-schema-changed", "unavailable"),
        ("custom-factory-rejects-config", "unavailable"),
        ("custom-disabled", "active"),
        ("attached-removed", "unavailable"),
        ("attached-disabled", "active"),
    ],
)
@pytest.mark.parametrize("interface", ["metadata", "mcp", "native"])
async def test_reopened_feed_respects_current_publish_policy(
    tmp_path, change, status, interface
):
    path = tmp_path / "broker.db"
    if change.startswith("custom"):
        initial = Croncierge(
            path,
            feed_types=[
                FeedType("pipeline", RolloutConfig, build_rollouts, publishable=True)
            ],
            catalog=False,
            scheduler="local",
        )
        await initial.create_feed("rollouts", "pipeline", {"repository": "org/repo"})
    else:
        initial = Croncierge(
            path,
            feeds=[Rollouts("rollouts", publishable=True)],
            catalog=False,
            scheduler="local",
        )
    async with Client(initial):
        kept = await initial.publish("rollouts", "before reopening")

    if change == "custom-schema-changed":
        reopened = Croncierge(
            path,
            feed_types=[
                FeedType(
                    "pipeline", UpdatedRolloutConfig, build_rollouts, publishable=True
                )
            ],
            catalog=False,
            scheduler="local",
        )
    elif change == "custom-factory-rejects-config":
        reopened = Croncierge(
            path,
            feed_types=[
                FeedType(
                    "pipeline",
                    RolloutConfig,
                    build_rollouts_for_new_repository,
                    publishable=True,
                )
            ],
            catalog=False,
            scheduler="local",
        )
    elif change == "custom-disabled":
        reopened = Croncierge(
            path,
            feed_types=[FeedType("pipeline", RolloutConfig, build_rollouts)],
            catalog=False,
            scheduler="local",
        )
    elif change == "attached-disabled":
        reopened = Croncierge(
            path, feeds=[Rollouts("rollouts")], catalog=False, scheduler="local"
        )
    else:
        reopened = Croncierge(path, catalog=False)

    async with Client(reopened) as client:
        if interface == "metadata":
            [summary] = await reopened.list_feeds()
            direct = await reopened.get_feed("rollouts")
            details = await client.call_tool("get_feed", {"name": "rollouts"})
            [mcp_summary] = (
                await client.call_tool("list_feeds", {})
            ).structured_content["result"]
            assert summary.status == mcp_summary["status"] == status
            assert direct.status == details.structured_content["status"] == status
            assert direct.publishable is mcp_summary["publishable"] is False
            assert (
                summary.publishable
                is details.structured_content["publishable"]
                is False
            )
            assert MESSAGE_EVENT not in details.structured_content["events"]
        elif interface == "mcp":
            with pytest.raises(ToolError):
                await client.call_tool(
                    "publish", {"feed": "rollouts", "message": "rejected"}
                )
        else:
            # Use the server's installed extension to cover the SDK emit path.
            with pytest.raises(ValueError):
                await reopened._broker.events.emit(
                    FeedEvent(
                        feed="rollouts",
                        type=MESSAGE_EVENT,
                        payload={"message": "rejected"},
                    )
                )

        assert (await reopened.list_events("rollouts")).events == [kept]

        if change == "custom-factory-rejects-config" and interface == "metadata":
            response = await client.call_tool(
                "update_feed",
                {"name": "rollouts", "config": {"repository": "org/new-repo"}},
            )
            assert response.structured_content["status"] == "active"
            assert response.structured_content["publishable"] is True
            assert MESSAGE_EVENT in response.structured_content["events"]
            restored = await reopened.publish(
                "rollouts", "after updating the repository"
            )
            assert (await reopened.list_events("rollouts")).events == [kept, restored]
