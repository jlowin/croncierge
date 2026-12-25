"""Local price fixtures. No stock or shopping service is contacted."""

import asyncio
import json
from collections import deque
from contextlib import aclosing
from datetime import UTC, datetime, timedelta

import httpx2
import pytest
from fastmcp import Client
from fastmcp_events import EventsClientExtension, poll_events_mcp, subscribe_events

from croncierge import FEED_EVENT, Feed, create_server, markets
from croncierge.markets import (
    PriceConfig,
    ProductPrice,
    StockConfig,
    StockQuote,
    alpaca_iex,
    price_feed_type,
    stock_feed_type,
)

START = datetime(2026, 7, 7, 15, tzinfo=UTC)


def quote(price, at=START, opening=None):
    return StockQuote(
        price=price,
        timestamp=at,
        open_price=100,
        open_timestamp=opening or at.replace(hour=4, minute=0, second=0),
    )


def build(factory, **settings):
    result = factory.build(factory.config_model(**settings))
    assert isinstance(result, Feed)
    return result


@pytest.mark.parametrize(
    "settings",
    [
        {},
        {"above": 100, "below": 90},
        {"above": 100, "percent": 1},
        {"percent": 0},
        {"below": True},
        {"percent": float("inf")},
        {"above": 0},
        {"above": 20, "key_id": "hidden"},
        {"above": 20, "symbol": "ABC?feed=sip"},
        {"above": 20, "symbol": "../A"},
    ],
)
def test_stock_configuration(settings):
    with pytest.raises(ValueError) as error:
        StockConfig.model_validate({"symbol": "ABC"} | settings)
    assert "hidden" not in str(error.value)


@pytest.mark.parametrize(
    "product", ["../id", "https://example.com", "#token", "123?name=x", "X" * 65]
)
def test_reject_invalid_product_ids(product):
    with pytest.raises(ValueError):
        PriceConfig(product=product, below=45)


async def test_product_crossings_preserve_state_and_currency():
    prices = deque([40, 55, 50, 45, 45, 40, 52, 48])

    async def lookup(product):
        assert product == "item-1"
        price = prices.popleft()
        return ProductPrice(price=price, currency="EUR" if price == 55 else "USD")

    source = build(price_feed_type(lookup), product="item-1", below=50)
    first = await source.read(None)
    assert first.events["1"].price == 40
    with pytest.raises(ValueError, match="currency"):
        await source.read(first.cursor)
    armed = await source.read(first.cursor)
    assert not armed.events
    hit = await source.read(armed.cursor)
    assert source.named_event(hit.events["2"]).name == "price.below"
    assert hit.events["2"].price == 45
    assert hit == await source.read(armed.cursor)
    assert await source.read(hit.cursor) is None
    reset = await source.read(hit.cursor)
    again = await source.read(reset.cursor)
    assert list(again.events) == ["3"]


async def test_stock_absolute_crossing_ignores_old_samples(monkeypatch):
    monkeypatch.setattr(markets, "_now", lambda: START + timedelta(minutes=5))
    old = START - timedelta(days=1)
    samples = deque(
        [
            quote(100),
            quote(101),
            quote(101, old),
            quote(101, START + timedelta(hours=1)),
            quote(101, START + timedelta(minutes=1), old),
            quote(99, START),
            quote(100, START + timedelta(minutes=2)),
            quote(102, START + timedelta(minutes=3)),
        ]
    )

    async def reader(symbol):
        assert symbol == "ABC"
        return samples.popleft()

    source = build(stock_feed_type(reader), symbol="ABC", above=100)
    first = await source.read(None)
    assert not first.events
    for _ in range(3):
        assert await source.read(first.cursor) is None
    hit = await source.read(first.cursor)
    assert source.named_event(hit.events["1"]).name == "stock.above"
    assert hit.events["1"].open_price is None
    assert await source.read(hit.cursor) is None
    reset = await source.read(hit.cursor)
    assert list((await source.read(reset.cursor)).events) == ["2"]


@pytest.mark.parametrize("percent", [3, -3])
async def test_daily_threshold_stays_quiet_after_flaps_and_reopens_next_day(
    monkeypatch, percent
):
    now = START
    monkeypatch.setattr(markets, "_now", lambda: now)
    price = 100
    bar = START - timedelta(days=1)

    async def reader(symbol):
        return quote(price, now, bar)

    def reopen():
        return build(stock_feed_type(reader), symbol="ABC", percent=percent)

    feed = reopen()
    assert await feed.read(None) is None
    bar = None
    first = await feed.read(None)
    assert not first.events
    now += timedelta(minutes=1)
    price = 100 + percent
    alert = await feed.read(first.cursor)
    event = alert.events["2026-07-07"]
    assert feed.named_event(event).name == "stock.percent"
    assert event.move_percent == percent and event.open_price == 100
    for current in (100, 100 + percent):
        price = current
        now += timedelta(minutes=1)
        assert await reopen().read(alert.cursor) is None
    now += timedelta(days=1)
    again = await reopen().read(alert.cursor)
    assert list(again.events) == ["2026-07-08"]


async def test_alpaca_iex_mock(monkeypatch, caplog):
    calls = []

    def respond(request):
        assert request.method == "GET"
        assert (
            str(request.url)
            == "https://data.alpaca.markets/v2/stocks/ABC/snapshot?feed=iex"
        )
        assert request.headers["APCA-API-KEY-ID"] == "fixture"
        assert request.headers["APCA-API-SECRET-KEY"] == "private-fixture"
        calls.append(request.url)
        if len(calls) > 1:
            return httpx2.Response(302, headers={"location": "https://example.com/"})
        data = {
            "symbol": "ABC",
            "latestTrade": {"p": 104.25, "t": "2026-07-07T15:00:00.123456789Z"},
            "dailyBar": {"o": 100, "t": "2026-07-07T04:00:00Z"},
        }
        return httpx2.Response(200, stream=httpx2.ByteStream(json.dumps(data).encode()))

    class Offline(httpx2.AsyncClient):
        def __init__(self, **kwargs):
            assert kwargs["trust_env"] is False and kwargs["follow_redirects"] is False
            super().__init__(transport=httpx2.MockTransport(respond), **kwargs)

    monkeypatch.setattr(httpx2, "AsyncClient", Offline)
    reader = alpaca_iex(key_id="fixture", secret_key="private-fixture")
    observed = await reader("ABC")
    assert observed.price == 104.25 and observed.open_price == 100
    assert observed.timestamp.microsecond == 123456
    feed = build(stock_feed_type(reader), symbol="ABC", percent=2)
    with pytest.raises(ValueError, match="reader failed") as error:
        await feed.read(None)
    assert "private-fixture" not in repr(feed) + caplog.text + str(error.value)
    assert len(calls) == 2


async def test_mcp_daily_percent_across_restarts(tmp_path, monkeypatch):
    path = tmp_path / "prices.db"
    now = START
    monkeypatch.setattr(markets, "_now", lambda: now)
    price = 100

    async def reader(symbol):
        return quote(price, now)

    def connect():
        return Client(
            create_server(path, feed_types=[stock_feed_type(reader)]),
            extensions=[EventsClientExtension()],
        )

    async def wait_checked(host):
        while True:
            detail = (
                await host.call_tool("get_feed", {"name": "watch"})
            ).structured_content
            if detail.get("check") and detail["check"]["status"] == "ok":
                return
            await asyncio.sleep(0.01)

    filters = {"feeds": ["watch"]}
    async with asyncio.timeout(5):
        async with connect() as caller:
            await caller.call_tool(
                "create_feed",
                {
                    "name": "watch",
                    "type": "stock",
                    "config": {"symbol": "ABC", "percent": 2},
                },
            )
            await wait_checked(caller)
            cursor = (await poll_events_mcp(caller, FEED_EVENT, filters)).cursor
        now += timedelta(minutes=1)
        price = 102
        async with connect() as worker:
            sub = subscribe_events(
                worker, FEED_EVENT, filters, cursor=cursor, delivery="push"
            )
            async with aclosing(aiter(sub)) as stream:
                event = await anext(stream)
                assert event.data["type"] == "stock.percent"
                assert event.data["payload"]["price"] == 102
        for current in (99, 104):
            price = current
            now += timedelta(minutes=1)
            async with connect() as worker:
                await wait_checked(worker)
                replay = await poll_events_mcp(
                    worker, FEED_EVENT, filters, cursor=cursor
                )
                assert [item.event_id for item in replay.events] == [event.event_id]


async def test_price_is_opt_in_and_redacts_reader_failures(tmp_path):
    async def reader(product):
        raise RuntimeError("secret-provider-credential")

    price = price_feed_type(reader)
    server = create_server(tmp_path / "market.db", feed_types=[price])
    async with Client(server) as client:
        available = {x.type for x in (await client.call_tool("list_feed_types")).data}
        assert "price" in available and "stock" not in available
        settings = {"product": "sku-001", "above": 10}
        preview = await client.call_tool(
            "create_feed",
            {"name": "alert", "type": "price", "preview": True, "config": settings},
        )
        assert set(preview.structured_content["events"]) == {"price.above"}
    source = build(price, **settings)
    with pytest.raises(ValueError, match="reader failed") as error:
        await source.read(None)
    assert "secret-provider-credential" not in str(error.value)


async def test_initial_daily_match_stays_silent_after_same_day_rearm(monkeypatch):
    now = START
    monkeypatch.setattr(markets, "_now", lambda: now)
    samples = deque([95, 94, 100, 95])

    async def reader(symbol):
        return quote(samples.popleft(), now)

    source = build(stock_feed_type(reader), symbol="ABC", percent=-5)
    first = await source.read(None)
    assert first.events["2026-07-07"].price == 95
    for _ in range(3):
        now += timedelta(minutes=1)
        assert await source.read(first.cursor) is None


async def test_initial_absolute_stock_match(monkeypatch):
    monkeypatch.setattr(markets, "_now", lambda: START)

    async def reader(symbol):
        return quote(99)

    feed = build(stock_feed_type(reader), symbol="ABC", below=100)
    first = await feed.read(None)
    assert feed.named_event(first.events["1"]).name == "stock.below"
    assert await feed.read(first.cursor) is None
