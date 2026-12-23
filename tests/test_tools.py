"""Exercise each public tool through the same MCP surface a host sees."""

from datetime import UTC, datetime, timedelta

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import EventsClientExtension, list_events

from croncierge import EVENT, create_server


@pytest.fixture
async def client(tmp_path):
    server = create_server(tmp_path / "agenda.db")
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        yield client


async def create(client, **params):
    args = {"name": "Release review", "when": "every 15m", **params}
    result = await client.call_tool("create_schedule", args)
    return result.structured_content


async def listing(client, **params):
    return (await client.call_tool("list_schedules", params)).structured_content[
        "result"
    ]


async def edit(client, schedule, **changes):
    args = {"schedule_id": schedule["id"], **changes}
    return (await client.call_tool("update_schedule", args)).structured_content


async def test_standalone_exposes_scheduling_and_publish_tools(client):
    tools = {t.name: t for t in await client.list_tools()}
    assert set(tools) == {
        "create_schedule",
        "list_schedules",
        "preview_schedule",
        "update_schedule",
        "cancel_schedule",
        "publish",
    }
    for name in ("list_schedules", "preview_schedule"):
        assert tools[name].annotations.read_only_hint
    assert tools["cancel_schedule"].annotations.idempotent_hint
    assert tools["cancel_schedule"].annotations.destructive_hint
    assert set(tools["create_schedule"].input_schema["properties"]) == {
        "name",
        "when",
        "timezone",
        "start",
        "until",
        "topic",
        "note",
        "context",
    }

    publish = tools["publish"].input_schema
    assert set(publish["properties"]) == {"topic", "message", "context"}
    assert set(publish["required"]) == {"topic", "message"}


async def test_event_discovery_matches_the_public_subscription_contract(client):
    events = {event.name: event for event in await list_events(client)}
    assert set(events) == {"schedule.fired", "message.published"}
    event = events[EVENT]
    assert set(event.delivery) == {"poll", "push"}
    assert set(event.input_schema["properties"]) == {"topic", "schedule_id"}
    assert set(event.payload_schema["properties"]) == {
        "schedule_id",
        "topic",
        "name",
        "scheduled_for",
        "note",
        "context",
    }

    message = events["message.published"]
    assert set(message.delivery) == {"poll", "push"}
    assert message.input_schema["required"] == ["topic"]
    assert message.input_schema["properties"]["topic"]["type"] == "string"
    assert set(message.input_schema["properties"]) == {"topic"}
    assert set(message.payload_schema["properties"]) == {"topic", "message", "context"}


async def test_preview_is_read_only_and_matches_anchored_creation(client):
    start = datetime.now(UTC) + timedelta(days=1)
    params = {
        "when": "every 15m",
        "start": start.isoformat(),
        "until": (start + timedelta(minutes=15)).isoformat(),
    }
    preview = await client.call_tool("preview_schedule", params)
    assert await listing(client) == []
    receipt = await create(client, **params)
    assert receipt["upcoming"] == preview.structured_content["result"]
    assert [datetime.fromisoformat(t) for t in receipt["upcoming"]] == [
        start,
        start + timedelta(minutes=15),
    ]


async def test_one_shot_receipt_has_only_its_deadline(client):
    receipt = await create(client, when="in 3h")
    schedule = receipt["schedule"]
    assert schedule["topic"] == "default"
    assert receipt["upcoming"] == [schedule["next_at"]]
    assert await listing(client) == [schedule]


async def test_names_may_repeat_without_overwriting_schedules(client):
    first = (await create(client))["schedule"]
    second = (await create(client))["schedule"]
    assert first["id"] != second["id"]
    assert await listing(client, schedule_id=first["id"]) == [first]
    assert await listing(client, schedule_id=second["id"]) == [second]


async def test_listing_paginates_by_deadline_then_paused(client):
    later = (await create(client, when="in 3h"))["schedule"]
    pause = (await create(client, when="in 1h"))["schedule"]
    sooner = (await create(client, when="in 2h"))["schedule"]
    paused = (await edit(client, pause, paused=True))["schedule"]
    assert await listing(client, limit=2) == [sooner, later]
    assert await listing(client, limit=2, offset=2) == [paused]
    assert await listing(client, include_paused=False) == [sooner, later]


async def test_topic_and_id_filters_intersect(client):
    match = (await create(client, topic="releases"))["schedule"]
    await create(client, topic="releases")
    assert await listing(client, topic="releases", schedule_id=match["id"]) == [match]
    assert await listing(client, topic="other", schedule_id=match["id"]) == []


async def test_pause_and_resume_preserve_a_future_deadline(client):
    initial = await create(client)
    schedule = initial["schedule"]
    paused = await edit(client, schedule, paused=True)
    assert paused["upcoming"] == []
    assert paused["schedule"]["paused"] is True
    assert await listing(client, include_paused=False) == []
    resumed = await edit(client, schedule, paused=False)
    assert resumed["schedule"] == initial["schedule"]
    assert resumed["upcoming"] == initial["upcoming"]
    assert datetime.fromisoformat(resumed["now"]) >= datetime.fromisoformat(
        initial["now"]
    )


async def test_snooze_replaces_just_the_next_deadline(client):
    initial = await create(client)
    first, second, third = initial["upcoming"]
    deferred = datetime.fromisoformat(first) + timedelta(minutes=1)
    result = await edit(client, initial["schedule"], snooze_until=deferred.isoformat())
    assert datetime.fromisoformat(result["upcoming"][0]) == deferred
    assert result["upcoming"][1:] == [second, third]


async def test_reroute_and_replace_payload_without_changing_timing(client):
    initial = (
        await create(client, topic="builds", note="Build 61", context={"build": 61})
    )["schedule"]
    updated = await edit(client, initial, topic="releases", note="", context={})
    assert updated["schedule"] == {
        **initial,
        "topic": "releases",
        "note": "",
        "context": {},
    }
    assert await listing(client, topic="builds") == []
    assert await listing(client, topic="releases") == [updated["schedule"]]


async def test_cancel_is_idempotent_and_removes_only_one_schedule(client):
    first = (await create(client))["schedule"]
    other = (await create(client))["schedule"]
    params = {"schedule_id": first["id"]}
    assert (await client.call_tool("cancel_schedule", params)).data is True
    assert (await client.call_tool("cancel_schedule", params)).data is False
    assert await listing(client) == [other]
    with pytest.raises(ToolError, match="not found"):
        await edit(client, first, paused=True)


@pytest.mark.parametrize(
    "changes",
    [
        {},
        {"paused": True, "snooze_until": "in 1h"},
        {"snooze_until": "in 5m"},
        {"context": {"text": "é" * 8200}, "topic": "other"},
        {"when": "every 1m"},
    ],
)
async def test_failed_edit_keeps_the_original_definition(client, changes):
    original = (await create(client))["schedule"]
    with pytest.raises(ToolError):
        await edit(client, original, **changes)
    assert await listing(client) == [original]


@pytest.mark.parametrize(
    "extra",
    [
        {"url": "https://example.org/hook"},
        {"tool": "publish"},
        {"token": "secret"},
        {"idempotency_key": "abc"},
        {"owner": "abc"},
        {"topic": "with spaces"},
        {"name": ""},
        {"note": "x" * 4097},
        {"when": "0 9 * * 1-5"},
    ],
)
async def test_invalid_create_cannot_leave_a_schedule_behind(client, extra):
    with pytest.raises(ToolError):
        await create(client, **extra)
    assert await listing(client) == []


@pytest.mark.parametrize("page", [{"limit": 0}, {"limit": 101}, {"offset": -1}])
async def test_reject_invalid_page_bounds(client, page):
    with pytest.raises(ToolError):
        await listing(client, **page)


async def test_receipt_clock_matches_relative_start_end_and_snooze(client):
    initial = await create(client, when="every 5m", start="in 10m", until="in 1h")
    now = datetime.fromisoformat(initial["now"])
    rule = initial["schedule"]["rule"]
    assert datetime.fromisoformat(rule["first"]) == now + timedelta(minutes=10)
    assert datetime.fromisoformat(rule["until"]) == now + timedelta(hours=1)
    result = await client.call_tool(
        "update_schedule",
        {"schedule_id": initial["schedule"]["id"], "snooze_until": "in 14m"},
    )
    updated = result.structured_content
    assert datetime.fromisoformat(updated["upcoming"][0]) == datetime.fromisoformat(
        updated["now"]
    ) + timedelta(minutes=14)
