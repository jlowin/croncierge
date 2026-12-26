"""Exercise the connected-feed guides with offline, server-bound providers."""

import asyncio
import json
import runpy
from contextlib import AsyncExitStack
from dataclasses import replace
from datetime import UTC, datetime

import httpx2
import pytest
from fastmcp import Client
from fastmcp_events import EventsClientExtension, poll_events_mcp
from support import next_push
from test_docs import DOCS, arguments, blocks

from croncierge import FEED_EVENT, Croncierge, Feed, markets, x_posts
from croncierge.broker import Broker

KEY = "synthetic-alpaca-key"
SECRET = "synthetic-alpaca-secret"
TOKEN = "synthetic-x-token"
POST_TEXT = "synthetic text not emitted"
BASELINE = "2026-12-21T15:00:00Z"
CHANGED = "2026-12-21T15:01:00Z"


@pytest.fixture
def offline_providers(tmp_path, monkeypatch):
    monkeypatch.setenv("APCA_API_KEY_ID", KEY)
    monkeypatch.setenv("APCA_API_SECRET_KEY", SECRET)
    monkeypatch.setenv("X_BEARER_TOKEN", TOKEN)
    monkeypatch.setattr(
        markets, "_now", lambda: datetime(2026, 12, 21, 15, 2, tzinfo=UTC)
    )

    path = tmp_path / "operator-prices.json"
    monkeypatch.setenv("PRODUCT_PRICES", str(path))
    starting_price = dict(arguments("catalog/prices.mdx"))[""]
    path.write_text(json.dumps(starting_price), encoding="utf-8")
    changed = False

    def alpaca(request):
        assert request.method == "GET"
        assert str(request.url) == (
            "https://data.alpaca.markets/v2/stocks/MSFT/snapshot?feed=iex"
        )
        assert request.headers["APCA-API-KEY-ID"] == KEY
        assert request.headers["APCA-API-SECRET-KEY"] == SECRET
        return httpx2.Response(
            200,
            json={
                "symbol": "MSFT",
                "latestTrade": {
                    "t": CHANGED if changed else BASELINE,
                    "p": 102.5 if changed else 100,
                },
                "dailyBar": {"o": 100, "t": "2026-12-21T05:00:00Z"},
            },
        )

    def twitter(request):
        assert request.method == "GET"
        assert request.url.scheme == "https" and request.url.host == "api.x.com"
        assert request.headers["Authorization"] == f"Bearer {TOKEN}"
        assert TOKEN not in str(request.url)
        if request.url.path == "/2/users/by/username/nasa":
            return httpx2.Response(
                200, json={"data": {"id": "123", "username": "NASA"}}
            )
        assert request.url.path == "/2/users/123/tweets"
        query = dict(request.url.params)
        if "since_id" not in query:
            assert query == {"post.fields": "author_id,created_at", "max_results": "5"}
            number = "100"
        else:
            assert query["since_id"] in {"100", "101"}
            assert query == {
                "post.fields": "author_id,created_at",
                "max_results": "100",
                "since_id": query["since_id"],
            }
            if not changed or query["since_id"] == "101":
                return httpx2.Response(200, json={"meta": {"result_count": 0}})
            number = "101"
        return httpx2.Response(
            200,
            json={
                "data": [
                    {
                        "id": number,
                        "author_id": "123",
                        "created_at": CHANGED if number == "101" else BASELINE,
                        "text": POST_TEXT,
                    }
                ],
                "meta": {"result_count": 1, "newest_id": number},
            },
        )

    monkeypatch.setattr(
        markets,
        "client",
        lambda: httpx2.AsyncClient(transport=httpx2.MockTransport(alpaca)),
    )
    monkeypatch.setattr(
        x_posts,
        "client",
        lambda: httpx2.AsyncClient(transport=httpx2.MockTransport(twitter)),
    )

    def advance():
        nonlocal changed
        next_price = path.with_suffix(".next")
        next_price.write_text(
            json.dumps({"item-1": {"price": 49, "currency": "USD"}}),
            encoding="utf-8",
        )
        next_price.replace(path)
        changed = True

    return advance


@pytest.mark.parametrize(
    ("guide", "filename", "event_type", "payload"),
    [
        (
            "stocks",
            "stock_server.py",
            "stock.percent",
            {
                "symbol": "MSFT",
                "price": 102.5,
                "timestamp": CHANGED,
                "threshold": 2,
                "open_price": 100,
                "move_percent": 2.5,
            },
        ),
        (
            "prices",
            "price_server.py",
            "price.below",
            {"product": "item-1", "price": 49, "currency": "USD", "threshold": 50},
        ),
        (
            "x",
            "x_server.py",
            "x.post",
            {
                "id": "101",
                "username": "nasa",
                "url": "https://x.com/i/status/101",
                "created_at": CHANGED,
            },
        ),
    ],
)
async def test_connected_guide_through_mcp(
    guide, filename, event_type, payload, tmp_path, monkeypatch, offline_providers
):
    page = f"catalog/{guide}.mdx"
    examples = dict(arguments(page))
    [tool] = [name for name in examples if name.startswith("create_")]
    request = examples[tool]
    filters = examples[FEED_EVENT]
    script = tmp_path / filename
    script.write_text(dict(blocks(DOCS / page, "python"))[filename], encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    launched = []

    def capture(server, **options):
        assert options == {"transport": "http", "host": "127.0.0.1", "port": 8765}
        launched.append(server)

    monkeypatch.setattr(Croncierge, "run", capture)
    runpy.run_path(str(script), run_name="__main__")
    [server] = launched

    normal_producer = Broker.producer

    def fast_producer(self, definition):
        source = normal_producer(self, definition)
        assert isinstance(source, Feed)
        return replace(source, every=0.05)

    monkeypatch.setattr(Broker, "producer", fast_producer)
    async with (
        Client(server, extensions=[EventsClientExtension()]) as client,
        asyncio.timeout(10),
        AsyncExitStack() as stack,
        asyncio.TaskGroup() as tasks,
    ):
        incoming, cursor = await next_push(client, FEED_EVENT, filters, stack, tasks)
        receipt = (await client.call_tool(tool, request)).structured_content
        settings = {k: v for k, v in receipt["config"].items() if v is not None}
        assert {"name": receipt["name"], **settings} == request
        assert event_type in receipt["events"]
        while True:
            detail = (
                await client.call_tool("get_feed", {"name": request["name"]})
            ).structured_content
            if (detail.get("check") or {}).get("status") == "ok":
                break
            await asyncio.sleep(0.01)
        assert not (
            await poll_events_mcp(client, FEED_EVENT, filters, cursor=cursor)
        ).events

        offline_providers()
        event = await incoming
        assert event.data == {
            "feed": request["name"],
            "type": event_type,
            "payload": payload,
        }
        replay = await poll_events_mcp(client, FEED_EVENT, filters, cursor=cursor)
        assert replay.events == [event]
        public = json.dumps(
            [receipt, detail, event.data, replay.model_dump(mode="json")]
        )
        assert all(value not in public for value in (KEY, SECRET, TOKEN, POST_TEXT))
