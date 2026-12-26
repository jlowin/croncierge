"""Exercise each public feed tool through MCP."""

from datetime import UTC, datetime, timedelta

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import EventsClientExtension, list_events

from croncierge import FEED_EVENT, create_server


@pytest.fixture
async def client(tmp_path):
    async with Client(
        create_server(tmp_path / "broker.db"), extensions=[EventsClientExtension()]
    ) as client:
        yield client


async def call(client, tool, /, **arguments):
    return (await client.call_tool(tool, arguments)).structured_content


async def clock(client, name="release-review", **config):
    return await call(
        client, "create_clock", name=name, **{"when": "every 15m", **config}
    )


async def listing(client, **filters):
    return (await call(client, "list_feeds", **filters))["result"]


async def test_standalone_tool_surface(client):
    tools = {tool.name: tool for tool in await client.list_tools()}
    assert set(tools) == {
        "list_feeds",
        "get_feed",
        "create_clock",
        "create_topic",
        "create_aggregate",
        "create_pypi_feed",
        "create_npm_feed",
        "create_github_feed",
        "create_incident_feed",
        "create_earthquake_feed",
        "create_weather_feed",
        "update_feed",
        "delete_feed",
        "publish",
        "list_events",
        "delete_event",
    }
    for name in (
        "list_feeds",
        "get_feed",
        "list_events",
    ):
        assert tools[name].annotations.read_only_hint
    for name in ("delete_feed", "delete_event"):
        assert tools[name].annotations.destructive_hint
        assert tools[name].annotations.idempotent_hint
    for name, fields in {
        "create_clock": {
            "name",
            "when",
            "timezone",
            "start",
            "until",
            "note",
            "context",
            "inbox",
            "retention",
            "preview",
        },
        "create_topic": {"name", "inbox", "retention", "preview"},
        "create_aggregate": {"name", "sources", "inbox", "retention", "preview"},
        "create_pypi_feed": {
            "name",
            "package",
            "every",
            "inbox",
            "retention",
            "preview",
        },
        "update_feed": {"name", "config", "paused", "snooze_until", "retention"},
        "list_feeds": {"type", "status", "inbox", "limit", "offset"},
        "publish": {"feed", "message", "context"},
        "list_events": {"feed", "limit", "after"},
        "delete_event": {"feed", "event_id"},
    }.items():
        assert set(tools[name].input_schema["properties"]) == fields


async def test_event_discovery_exposes_native_envelope_and_logical_clock_schema(client):
    events = await list_events(client)
    assert FEED_EVENT == "feed.event"
    assert [event.name for event in events] == [FEED_EVENT]
    assert set(events[0].delivery) == {"poll", "push"}
    assert set(events[0].payload_schema["required"]) == {"feed", "type", "payload"}
    detail = await clock(client)
    assert detail["subscription"] == {
        "name": FEED_EVENT,
        "arguments": {"feeds": ["release-review"]},
    }
    assert set(detail["events"]) == {"clock.fired"}
    assert set(detail["events"]["clock.fired"]["properties"]) == {
        "scheduled_for",
        "note",
        "context",
    }


async def test_preview_is_read_only_and_matches_anchored_creation(client):
    start = datetime.now(UTC) + timedelta(days=1)
    config = {
        "when": "every 15m",
        "start": start.isoformat(),
        "until": (start + timedelta(minutes=15)).isoformat(),
    }
    args = {"name": "release-review", **config}
    preview = await call(client, "create_clock", **args, preview=True)
    assert preview["preview"] is True
    assert await listing(client) == []
    receipt = await call(client, "create_clock", **args)
    assert receipt["preview"] is False
    assert receipt["upcoming"] == preview["upcoming"]
    assert [datetime.fromisoformat(t) for t in receipt["upcoming"]] == [
        start,
        start + timedelta(minutes=15),
    ]
    saved = await call(client, "get_feed", name="release-review")
    assert saved["config"] == receipt["config"]
    assert saved["upcoming"] == receipt["upcoming"]


async def test_aggregate_preview_checks_dependencies_without_creating_a_feed(client):
    args = {"name": "combined", "sources": ["source"]}
    with pytest.raises(ToolError):
        await call(client, "create_aggregate", **args, preview=True)
    assert await listing(client) == []

    await call(client, "create_topic", name="source")
    preview = await call(client, "create_aggregate", **args, preview=True)
    assert preview["preview"] is True
    assert set(preview["events"]) == {"message.published"}
    assert [feed["name"] for feed in await listing(client)] == ["source"]


async def test_preview_rejects_duplicate_feed_name_without_overwriting_it(client):
    await call(client, "create_topic", name="original")
    with pytest.raises(ToolError):
        await call(
            client,
            "create_clock",
            name="original",
            when="in 1h",
            preview=True,
        )
    [original] = await listing(client)
    assert original["name"] == "original"
    assert original["type"] == "topic"


async def test_one_shot_receipt_has_only_its_deadline(client):
    receipt = await clock(client, when="in 3h")
    assert receipt["status"] == "active"
    assert receipt["upcoming"] == [receipt["next_at"]]
    [summary] = await listing(client)
    assert set(summary) == {
        "name",
        "type",
        "status",
        "inbox",
        "retention",
        "publishable",
        "next_at",
    }
    assert summary == {key: receipt[key] for key in summary}


async def test_name_collision_keeps_existing_definition(client):
    original = await clock(client, when="in 1h")
    with pytest.raises(ToolError):
        await call(client, "create_topic", name="release-review")
    saved = await call(client, "get_feed", name="release-review")
    assert saved["type"] == "clock"
    assert saved["next_at"] == original["next_at"]


async def test_listing_filters_intersect_and_pagination_is_alphabetical(client):
    await clock(client, "zebra", when="in 1h")
    await call(client, "update_feed", name="zebra", paused=True)
    await clock(client, "aardvark", when="in 2h")
    await call(client, "create_topic", name="moose", inbox=True)
    assert [item["name"] for item in await listing(client, limit=2)] == [
        "aardvark",
        "moose",
    ]
    assert [item["name"] for item in await listing(client, limit=2, offset=2)] == [
        "zebra",
    ]
    assert [
        item["name"]
        for item in await listing(client, type="clock", status="active", inbox=False)
    ] == ["aardvark"]
    assert await listing(client, type="clock", status="active", inbox=True) == []


async def test_pause_and_resume_preserve_a_future_deadline(client):
    initial = await clock(client)
    paused = await call(client, "update_feed", name=initial["name"], paused=True)
    assert paused["upcoming"] == []
    assert paused["status"] == "paused"
    assert await listing(client, status="active") == []
    resumed = await call(client, "update_feed", name=initial["name"], paused=False)
    assert resumed["status"] == "active"
    assert resumed["upcoming"] == initial["upcoming"]


async def test_snooze_replaces_just_the_next_deadline(client):
    initial = await clock(client)
    first, second, third = initial["upcoming"]
    deferred = datetime.fromisoformat(first) + timedelta(minutes=1)
    result = await call(
        client, "update_feed", name=initial["name"], snooze_until=deferred.isoformat()
    )
    assert datetime.fromisoformat(result["upcoming"][0]) == deferred
    assert result["upcoming"][1:] == [second, third]


async def test_partial_config_update_replaces_payload_without_changing_timing(client):
    initial = await clock(client, note="Build 61", context={"build": 61})
    updated = await call(
        client, "update_feed", name=initial["name"], config={"note": ""}
    )
    assert updated["config"] == {**initial["config"], "note": ""}
    assert updated["upcoming"] == initial["upcoming"]


async def test_delete_is_idempotent_and_removes_only_one_feed(client):
    await clock(client, "first")
    await clock(client, "other")
    for expected in (True, False):
        result = await client.call_tool("delete_feed", {"name": "first"})
        assert result.data is expected
    assert [item["name"] for item in await listing(client)] == ["other"]
    with pytest.raises(ToolError):
        await call(client, "update_feed", name="first", paused=True)


@pytest.mark.parametrize(
    "changes",
    [
        {},
        {"paused": True, "snooze_until": "in 1h"},
        {"snooze_until": "in 5m"},
        {"config": {"context": {"text": "é" * 8200}}},
        {"config": {"callback_url": "https://example.invalid"}},
        {"retention": "367d"},
    ],
)
async def test_failed_edit_keeps_the_original_definition(client, changes):
    original = await clock(client)
    with pytest.raises(ToolError):
        await call(client, "update_feed", name=original["name"], **changes)
    saved = await call(client, "get_feed", name=original["name"])
    for field in ("status", "config", "upcoming", "retention"):
        assert saved[field] == original[field]


@pytest.mark.parametrize(
    "overrides",
    [
        {"url": "https://example.invalid"},
        {"tool": "publish"},
        {"token": "secret"},
        {"owner": "abc"},
        {"type": "clock"},
        {"config": {"note": "Nested settings"}},
        {"name": "with spaces"},
        {"name": ""},
        {"note": "x" * 4097},
        {"when": "0 9 * * 1-5"},
        {"inbox": True, "retention": "1h"},
    ],
)
async def test_invalid_create_cannot_leave_a_feed_behind(client, overrides):
    args = {"name": "alarm", "when": "in 1h"}
    with pytest.raises(ToolError):
        await call(client, "create_clock", **(args | overrides))
    assert await listing(client) == []


@pytest.mark.parametrize("page", [{"limit": 0}, {"limit": 101}, {"offset": -1}])
async def test_reject_invalid_page_bounds(client, page):
    with pytest.raises(ToolError):
        await listing(client, **page)


async def test_receipt_clock_matches_relative_start_end_and_snooze(client):
    initial = await clock(client, when="every 5m", start="in 10m", until="in 20m")
    now = datetime.fromisoformat(initial["now"])
    assert [datetime.fromisoformat(t) for t in initial["upcoming"]] == [
        now + timedelta(minutes=offset) for offset in (10, 15, 20)
    ]
    updated = await call(
        client, "update_feed", name=initial["name"], snooze_until="in 14m"
    )
    assert datetime.fromisoformat(updated["upcoming"][0]) == datetime.fromisoformat(
        updated["now"]
    ) + timedelta(minutes=14)
