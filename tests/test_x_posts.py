"""Offline contract tests. Every X request must use a mock transport."""

import json
from datetime import UTC, datetime

import httpx2
import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError

from croncierge import Croncierge, Feed, x_posts
from croncierge.x_posts import XConfig, x_feed_type

TOKEN = "synthetic-token"
LOOKUP = {"data": {"id": "123", "username": "Demo", "name": "Demo profile"}}


def page(*ids, token=None):
    meta: dict[str, int | str] = {"result_count": len(ids)}
    response: dict = {"meta": meta}
    if ids:
        response["data"] = [
            {
                "id": str(key),
                "created_at": "2026-12-25T11:12:13Z",
                "author_id": "123",
                "text": "never forward this",
            }
            for key in ids
        ]
        meta["newest_id"] = str(max(ids))
    if token:
        meta["next_token"] = token
    return response


@pytest.fixture(autouse=True)
def api(monkeypatch):
    calls = []
    responses = []

    def reply(request):
        assert request.method == "GET" and request.url.host == "api.x.com"
        assert request.url.scheme == "https"
        assert request.headers["Authorization"] == f"Bearer {TOKEN}"
        assert TOKEN not in str(request.url)
        calls.append(request)
        data = responses.pop(0)
        if isinstance(data, httpx2.Response):
            return data
        return httpx2.Response(200, json=data)

    monkeypatch.setattr(
        x_posts,
        "client",
        lambda: httpx2.AsyncClient(transport=httpx2.MockTransport(reply)),
    )
    return calls, responses


def timeline(max_pages=5):
    kind = x_feed_type(
        bearer_token=TOKEN, allowed_accounts=["DEMO"], max_pages=max_pages
    )
    source = kind.build(XConfig(username="demo"))
    assert isinstance(source, Feed)
    assert TOKEN not in repr(source)
    return source


async def test_baseline_pagination_dedup_and_no_post_text(api):
    calls, responses = api
    responses.extend(
        [
            LOOKUP,
            page(99, 98, token="older"),
            page(102, 101, token="page2"),
            page(101, 100),
            page(),
        ]
    )
    source = timeline()
    base = await source.read(None)
    assert base and not base.events and TOKEN not in base.cursor
    assert calls[0].url.path == "/2/users/by/username/demo"
    assert calls[1].url.params["max_results"] == "5"
    batch = await source.read(base.cursor)
    assert batch and list(batch.events) == ["100", "101", "102"]
    assert batch.events["101"] == x_posts.XPost(
        id="101",
        username="demo",
        url="https://x.com/i/status/101",
        created_at=datetime(2026, 12, 25, 11, 12, 13, tzinfo=UTC),
    )
    assert "never forward" not in repr(batch)
    assert await source.read(batch.cursor) is None
    for call in calls[2:4]:
        assert call.url.path == "/2/users/123/tweets"
        assert call.url.params["since_id"] == "99"
        assert call.url.params["post.fields"] == "author_id,created_at"
    assert calls[3].url.params["pagination_token"] == "page2"
    assert calls[-1].url.params["since_id"] == "102"


async def test_empty_baseline_failed_second_page_and_retry(api):
    calls, responses = api
    responses.extend(
        [
            LOOKUP,
            page(),
            page(42, token="more"),
            httpx2.Response(429, headers={"Retry-After": "3600"}),
            page(42, 41),
        ]
    )
    source = timeline()
    base = await source.read(None)
    assert base and not base.events
    with pytest.raises(httpx2.HTTPStatusError) as failure:
        await source.read(base.cursor)
    assert failure.value.response.status_code == 429
    assert TOKEN not in str(failure.value)
    batch = await source.read(base.cursor)
    assert batch and list(batch.events) == ["41", "42"]
    assert "since_id" not in calls[-1].url.params


async def test_overflow_is_durable_and_does_not_repeat_paid_calls(api, caplog):
    calls, responses = api
    responses.extend(
        [LOOKUP, page(40), page(43, token="more"), page(43, token="more"), page(42, 41)]
    )
    source = timeline(1)
    base = await source.read(None)
    assert base
    blocked = await source.read(base.cursor)
    assert (
        blocked
        and not blocked.events
        and json.loads(blocked.cursor)["since_id"] == "40"
    )
    with pytest.raises(ValueError, match="max_pages"):
        await timeline(1).read(blocked.cursor)
    assert len(calls) == 3 and "stopped" in caplog.text and TOKEN not in caplog.text
    caught_up = await timeline(2).read(blocked.cursor)
    assert caught_up and list(caught_up.events) == ["41", "42", "43"]


@pytest.mark.parametrize(
    "invalid",
    [
        {"data": []},
        {"meta": {"result_count": 1}},
        {**page(88), "errors": [{"title": "Partial result"}]},
        {"meta": {"result_count": 1}, "data": [{"id": "88", "author_id": "123"}]},
        {
            "meta": {"result_count": 1},
            "data": [
                {"id": "88", "author_id": "456", "created_at": "2026-12-25T12:00:00Z"}
            ],
        },
    ],
)
async def test_incomplete_results_never_advance(api, invalid):
    _, responses = api
    responses.extend([LOOKUP, page(87), invalid, page(88)])
    source = timeline()
    base = await source.read(None)
    assert base
    with pytest.raises(ValueError):
        await source.read(base.cursor)
    result = await source.read(base.cursor)
    assert result and list(result.events) == ["88"]


async def test_no_redirects_or_upstream_path_injection(api):
    calls, responses = api
    responses.extend(
        [
            httpx2.Response(302, headers={"Location": "https://invalid.example"}),
            {"data": {"id": "../other", "username": "demo"}},
        ]
    )
    with pytest.raises(httpx2.HTTPStatusError):
        await timeline().read(None)
    with pytest.raises(ValueError):
        await timeline().read(None)
    assert len(calls) == 2


async def test_explicit_operator_binding_and_mcp_preview_update(tmp_path, api):
    calls, _ = api
    path = tmp_path / "broker.db"
    assert "x" not in {t.type for t in await Croncierge(path).list_feed_types()}
    kind = x_feed_type(bearer_token=TOKEN, allowed_accounts=["demo", "demo2"])
    server = Croncierge(path, feed_types=[kind], scheduler="dagster")
    async with Client(server) as host:
        params = {"name": "updates", "type": "x", "config": {"username": "Demo"}}
        preview = await host.call_tool("create_feed", {**params, "preview": True})
        assert preview.data.config == {"username": "demo", "every": "15m"}
        assert not await server.list_feeds()
        assert TOKEN not in repr(preview)
        await host.call_tool("create_feed", params)
        store = server._broker.store
        assert store.record(
            store.get("updates"),
            {},
            previous=None,
            position="opaque",
            now=datetime.now(UTC),
        )
        await host.call_tool(
            "update_feed", {"name": "updates", "config": {"every": "30m"}}
        )
        assert store.position(store.get("updates")) == "opaque"
        for patch in [
            {"username": "other"},
            {"username": "@demo"},
            {"username": "demo/../evil"},
            {"bearer_token": "other"},
            {"every": "0m"},
        ]:
            with pytest.raises(ToolError):
                await host.call_tool(
                    "update_feed", {"name": "updates", "config": patch}
                )
        await host.call_tool(
            "update_feed", {"name": "updates", "config": {"username": "demo2"}}
        )
        assert store.position(store.get("updates")) is None
        assert not calls
        assert TOKEN not in repr(await server.get_feed("updates"))
