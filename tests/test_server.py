import asyncio
from contextlib import aclosing
from datetime import timedelta

import httpx
import pytest
from fastmcp import Client, FastMCP
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from fastmcp_events import (
    EventsClientExtension,
    EventsExtension,
    new_webhook_secret,
    poll_events_mcp,
    subscribe_events,
)
from mcp.shared.exceptions import MCPError
from support import serve

from croncierge import FEED_EVENT, AllowedWebhooks, create_server


def test_only_approved_webhook_origins(tmp_path):
    hooks = AllowedWebhooks(["https://example.org"])
    assert hooks.max_ttl == timedelta(days=1)
    secret = new_webhook_secret()
    hooks._check_target("https://example.org/hooks?id=1", secret)
    for url in (
        "https://other.example.org/hooks",
        "https://example.org:8443/h",
        "https://other.com@example.org/x",
        "http://example.org/",
    ):
        with pytest.raises(MCPError):
            hooks._check_target(url, secret)
    with pytest.raises(ValueError):
        create_server(tmp_path / "cron.db", webhooks=hooks)


async def test_transport_filters_and_live_start(tmp_path):
    server = create_server(tmp_path / "cron.db")
    async with (
        Client(server, extensions=[EventsClientExtension()]) as client,
        asyncio.timeout(10),
    ):
        wildcard = {"all": True}
        cursor = (await poll_events_mcp(client, FEED_EVENT, wildcard)).cursor
        await client.call_tool("create_feed", {"name": "red"})
        red = await client.call_tool("publish", {"feed": "red", "message": "Ready"})
        created = await client.call_tool(
            "create_feed",
            {"name": "green", "type": "clock", "config": {"when": "in 1s"}},
        )
        stream = subscribe_events(
            client, FEED_EVENT, {"feeds": ["green"]}, delivery="push", cursor=cursor
        )
        async with aclosing(aiter(stream)) as events:
            received = await anext(events)
        assert received.data == {
            "feed": "green",
            "type": "clock.fired",
            "payload": {
                "scheduled_for": created.structured_content["next_at"],
                "note": "",
                "context": {},
            },
        }
        assert not (await poll_events_mcp(client, FEED_EVENT, wildcard)).events
        all_events = (
            await poll_events_mcp(client, FEED_EVENT, wildcard, cursor=cursor)
        ).events
        assert [event.event_id for event in all_events] == [
            red.structured_content["event_id"],
            received.event_id,
        ]
        clocks = (
            await poll_events_mcp(
                client, FEED_EVENT, {"types": ["clock.fired"]}, cursor=cursor
            )
        ).events
        assert clocks == [received]
        assert not (
            await poll_events_mcp(
                client,
                FEED_EVENT,
                {"feeds": ["red"], "types": ["clock.fired"]},
                cursor=cursor,
            )
        ).events
        assert not (
            await poll_events_mcp(
                client, FEED_EVENT, {"feeds": ["blue"]}, cursor=cursor
            )
        ).events


async def test_successful_creation_matches_saved_clock_at_calendar_limit(tmp_path):
    async with Client(create_server(tmp_path / "calendar.db")) as client:
        result = await client.call_tool(
            "create_feed",
            {
                "name": "archive",
                "type": "clock",
                "config": {"when": "every 366d", "start": "9998-12-31T12:00Z"},
            },
        )
        assert result.structured_content["upcoming"] == ["9998-12-31T12:00:00Z"]
        saved = await client.call_tool("get_feed", {"name": "archive"})
        assert (
            saved.structured_content["upcoming"]
            == result.structured_content["upcoming"]
        )


async def test_clock_delivery_uses_committed_log_without_emit(tmp_path, monkeypatch):
    attempted = []

    async def unavailable_emit(self, event, **kwargs):
        attempted.append(event)
        raise RuntimeError("Delivery unavailable")

    monkeypatch.setattr(EventsExtension, "emit", unavailable_emit)
    server = create_server(tmp_path / "failure.db")
    async with (
        Client(server, extensions=[EventsClientExtension()]) as client,
        asyncio.timeout(10),
    ):
        filters = {"types": ["clock.fired"]}
        start = await poll_events_mcp(client, FEED_EVENT, filters)
        for name in ("first", "second"):
            await client.call_tool(
                "create_feed",
                {"name": name, "type": "clock", "config": {"when": "in 1s"}},
            )
        stream = subscribe_events(
            client, FEED_EVENT, filters, delivery="push", cursor=start.cursor
        )
        async with aclosing(aiter(stream)) as events:
            received = [await anext(events), await anext(events)]
        assert [event.data["feed"] for event in received] == ["first", "second"]
        assert attempted == []
        for event in received:
            name = event.data["feed"]
            saved = await client.call_tool("get_feed", {"name": name})
            assert saved.structured_content["status"] == "completed"
            history = await client.call_tool("list_events", {"feed": name})
            assert [
                item["event_id"] for item in history.structured_content["events"]
            ] == [event.event_id]


async def test_authenticated_worker_composes_on_http_after_caller_disconnects(tmp_path):
    tokens = StaticTokenVerifier(
        tokens={
            "creator-token": {"client_id": "creator", "sub": "owner"},
            "worker-token": {"client_id": "worker", "sub": "owner"},
        }
    )
    broker = create_server(tmp_path / "broker.db", auth=tokens, catalog=False)
    reports = FastMCP("Reports")

    @reports.tool
    def review(build: int) -> str:
        return f"Reviewed build {build}"

    async with (
        serve(broker.http_app()) as (url, _),
        asyncio.timeout(15),
        Client(reports) as reports_client,
    ):
        endpoint = url + "/mcp"
        async with httpx.AsyncClient(trust_env=False) as http:
            for headers in ({}, {"Authorization": "Bearer wrong"}):
                response = await http.post(endpoint, headers=headers, json={})
                assert response.status_code == 401
        async with Client(
            endpoint, auth="worker-token", extensions=[EventsClientExtension()]
        ) as worker:
            subscription = subscribe_events(
                worker, FEED_EVENT, {"feeds": ["review"]}, delivery="push"
            )
            async with (
                aclosing(aiter(subscription)) as stream,
                asyncio.TaskGroup() as tasks,
            ):
                incoming = tasks.create_task(anext(stream))
                while subscription.cursor is None:
                    assert not incoming.done()
                    await asyncio.sleep(0.01)
                async with Client(endpoint, auth="creator-token") as caller:
                    await caller.call_tool(
                        "create_feed",
                        {
                            "name": "review",
                            "type": "clock",
                            "config": {"when": "in 2s", "context": {"build": 61}},
                        },
                    )
                assert not caller.is_connected()
                assert not incoming.done()
                event = await incoming
        result = await reports_client.call_tool(
            "review", event.data["payload"]["context"]
        )
        assert result.data == "Reviewed build 61"
