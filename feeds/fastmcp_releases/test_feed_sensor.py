"""Exercise the reusable Dagster adapter with feeds unrelated to PyPI."""

from importlib import import_module
from unittest.mock import AsyncMock, MagicMock

import pytest
from pydantic import BaseModel

from croncierge import Batch, MCPFeed, Message, feed

dg = pytest.importorskip("dagster")
adapter = import_module("croncierge.dagster")


def evaluate(sensor, cursor=None):
    with dg.build_sensor_context(cursor=cursor) as context:
        return sensor.evaluate_tick(context)


def test_user_feed_loads_with_distinct_sensor_names_and_publishes_a_batch(monkeypatch):
    cursors = []

    @feed("warehouse.stock-updates", every=2.1)
    async def stock(cursor):
        cursors.append(cursor)
        if cursor is not None:
            return None
        return Batch(
            "warehouse:3",
            {
                "new": Message(
                    topic="stock",
                    message="New stock",
                    context={"stock": [{"count": 3}], "env": "literal"},
                ),
                "updated": Message(topic="stock", message="Updated stock"),
            },
        )

    @feed("weather/observations", every=0.2)
    async def weather(cursor):
        return None

    stock_sensor = adapter.feed_sensor(stock)
    weather_sensor = adapter.feed_sensor(weather)
    assert stock_sensor.name == "watch_warehouse_stock_updates"
    assert weather_sensor.name == "watch_weather_observations"
    assert stock_sensor.minimum_interval_seconds == 3
    assert weather_sensor.minimum_interval_seconds == 1
    assert adapter.feed_sensor(stock, name="check_stock").name == "check_stock"

    definitions = dg.Definitions(sensors=[stock_sensor, weather_sensor])
    dg.Definitions.validate_loadable(definitions)
    job = definitions.resolve_job_def("publish_message")
    assert [node.name for node in job.nodes] == ["publish"]
    tick = evaluate(stock_sensor)
    assert tick.cursor == "warehouse:3"
    assert [request.run_key for request in tick.run_requests] == [
        "warehouse.stock-updates:new",
        "warehouse.stock-updates:updated",
    ]
    repeated = evaluate(stock_sensor, tick.cursor)
    assert not repeated.run_requests and repeated.cursor == tick.cursor
    assert cursors == [None, "warehouse:3"]

    client = MagicMock()
    call = AsyncMock()
    call.side_effect = [
        MagicMock(structured_content={"topic": "stock", "event_id": "event-1"}),
        MagicMock(structured_content={"topic": "stock", "event_id": "event-2"}),
    ]
    client.call_tool = call
    monkeypatch.setattr(adapter, "publisher", lambda: client)

    for index, request in enumerate(tick.run_requests, start=1):
        result = job.execute_in_process(run_config=request.run_config)
        assert result.success
        assert result.output_for_node("publish") == f"event-{index}"

    assert [invocation.args for invocation in call.await_args_list] == [
        (
            "publish",
            {
                "topic": "stock",
                "message": "New stock",
                "context": {"stock": [{"count": 3}], "env": "literal"},
            },
        ),
        ("publish", {"topic": "stock", "message": "Updated stock", "context": {}}),
    ]


class Reading(BaseModel):
    station: str


class LiveFeed(MCPFeed):
    def transform(self, event):
        return None


@feed("weather", every=30, model=Reading)
async def observations(cursor):
    return Batch(
        "next", {"first": Reading(station="A"), "second": Reading(station="B")}
    )


def test_explicit_transform_can_select_or_skip_items():
    seen = []

    def project(payload):
        assert isinstance(payload, Reading)
        seen.append(payload.station)
        if payload.station == "A":
            return Message(topic="weather", message=payload.station)
        return None

    sensor = adapter.feed_sensor(observations, transform=project)
    tick = evaluate(sensor, "previous")
    assert tick.cursor == "next"
    assert [request.run_key for request in tick.run_requests] == ["weather:first"]
    assert seen == ["A", "B"]
    skipped = evaluate(adapter.feed_sensor(observations, transform=lambda _: None))
    assert skipped.cursor == "next" and not skipped.run_requests

    invalid = adapter.feed_sensor(
        observations, transform=MagicMock(return_value={"topic": "weather"})
    )
    with pytest.raises(TypeError, match="Message"):
        evaluate(invalid)


def test_failed_transform_batch_can_retry_from_same_cursor(monkeypatch):
    cursors = []

    @feed("weather-retry", every=30, model=Reading)
    async def source(cursor):
        cursors.append(cursor)
        return Batch(
            "next", {"first": Reading(station="A"), "second": Reading(station="B")}
        )

    calls = []

    def project(payload):
        calls.append(payload.station)
        if len(calls) == 2:
            raise RuntimeError("transform error")
        return Message(topic="weather", message=payload.station)

    publisher = MagicMock()
    monkeypatch.setattr(adapter, "publisher", publisher)
    sensor = adapter.feed_sensor(source, transform=project)
    with pytest.raises(RuntimeError, match="transform error"):
        evaluate(sensor, "previous")
    retried = evaluate(sensor, "previous")
    assert retried.cursor == "next"
    assert [request.run_key for request in retried.run_requests] == [
        "weather-retry:first",
        "weather-retry:second",
    ]
    assert calls == ["A", "B", "A", "B"]
    assert cursors == ["previous", "previous"]
    publisher.assert_not_called()


def test_rejects_push_feeds_and_unmapped_typed_feeds():
    upstream = LiveFeed(name="upstream", client=MagicMock(), event="weather.reading")
    with pytest.raises(TypeError, match="polling Feed"):
        adapter.feed_sensor(upstream)  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError, match="transform"):
        adapter.feed_sensor(observations)


def test_async_transform_is_rejected_during_sensor_construction():
    async def project(payload):
        return Message(topic="weather", message="Reading")

    with pytest.raises(TypeError, match="synchronous"):
        adapter.feed_sensor(observations, transform=project)  # ty: ignore[invalid-argument-type]
