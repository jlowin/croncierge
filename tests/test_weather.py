"""Exercise local calendar boundaries and NWS data without external requests."""

from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import httpx2
import pytest
from fastmcp import Client

from croncierge import Croncierge, SQLiteStore, weather

SEATTLE = {"latitude": 47.6062, "longitude": -122.3321}
ZONE = ZoneInfo("America/Los_Angeles")


def hourly(start, hours, summary="Rain Likely", percent=50):
    periods = []
    for n in range(hours):
        stamp = start + timedelta(hours=n)
        periods.append(
            {
                "startTime": stamp.isoformat(),
                "endTime": (stamp + timedelta(hours=1)).isoformat(),
                "shortForecast": summary,
                "probabilityOfPrecipitation": {
                    "unitCode": "wmoUnit:percent",
                    "value": percent,
                },
            }
        )
    return weather._Hourly.model_validate({"periods": periods})


@pytest.mark.parametrize(("month", "day", "hours"), [(3, 8, 23), (11, 1, 25)])
def test_dst_days_and_date_checkpoint(month, day, hours):
    config = weather.RainConfig.model_validate(SEATTLE)
    start = datetime(2026, month, day, tzinfo=ZONE).astimezone(UTC)
    now = start - timedelta(minutes=15)  # already tomorrow in UTC
    dry = hourly(start, hours, "Snow Showers", 99)
    wet = hourly(start, hours)
    wet.periods[-1].shortForecast = "Light Drizzle"
    wet.periods[-1].probabilityOfPrecipitation.value = 80
    baseline = weather._forecast(config, ZONE, dry, now, None)
    assert baseline and not baseline.events
    changed = weather._forecast(config, ZONE, wet, now, baseline.cursor)
    key = start.astimezone(ZONE).date().isoformat()
    assert changed and changed.cursor == key and list(changed.events) == [key]
    event = changed.events[key]
    assert isinstance(event, weather.RainForecast)
    assert event.hour.hour == 23 and event.probability == 80
    assert weather._forecast(config, ZONE, dry, now, key) is None
    assert weather._forecast(config, ZONE, wet, now, key) is None
    initial_wet = weather._forecast(config, ZONE, wet, now, None)
    assert initial_wet and not initial_wet.events and initial_wet.cursor == key
    wet.periods.pop()
    with pytest.raises(ValueError, match="Incomplete"):
        weather._forecast(config, ZONE, wet, now, key)


def test_today_ignores_prior_hours_and_checks_threshold():
    now = datetime(2026, 12, 25, 23, 30, tzinfo=ZONE)
    periods = hourly(now.astimezone(UTC).replace(minute=0) - timedelta(hours=1), 2)
    config = weather.RainConfig.model_validate(dict(SEATTLE, day="today"))
    periods.periods[-1].probabilityOfPrecipitation.value = 49
    assert weather._forecast(config, ZONE, periods, now, "2026-12-24") is None
    periods.periods[-1].probabilityOfPrecipitation.value = 50
    changed = weather._forecast(config, ZONE, periods, now, "2026-12-24")
    assert changed and changed.cursor == "2026-12-25"


async def test_dagster_rain_restart_and_origin_safety(tmp_path, monkeypatch):
    dagster = pytest.importorskip("croncierge.dagster")
    import asyncio

    from test_dagster import tick, wait_due

    path = tmp_path / "rain.db"
    store = SQLiteStore(path)
    server = Croncierge(path, scheduler="dagster")
    forecast = hourly(
        datetime.now(UTC).replace(minute=0, second=0, microsecond=0), 72, "Cloudy"
    )
    statuses = iter([200, 429, 200, 200])

    def reply(request):
        assert request.headers["User-Agent"].startswith("Croncierge")
        if str(request.url) == "https://api.weather.gov/points/47.6062,-122.3321":
            return httpx2.Response(
                200,
                json={
                    "properties": {
                        "gridId": "SEW",
                        "gridX": 124,
                        "gridY": 67,
                        "timeZone": ZONE.key,
                        "forecastHourly": "https://invalid.example/ignored",
                    }
                },
            )
        assert (
            str(request.url)
            == "https://api.weather.gov/gridpoints/SEW/124,67/forecast/hourly"
        )
        return httpx2.Response(
            next(statuses), json={"properties": forecast.model_dump(mode="json")}
        )

    monkeypatch.setattr(
        weather,
        "client",
        lambda: httpx2.AsyncClient(transport=httpx2.MockTransport(reply)),
    )
    sensor = dagster.feed_sensor(path)

    def make_due():
        with store._transaction(write=True) as db:
            db.execute("UPDATE feed_polls SET checked=0,retry_after=0")

    async with Client(server), asyncio.timeout(8):
        await server.create_feed("umbrella", type="rain", config=SEATTLE)
        await wait_due(store, "umbrella")
        assert await tick(sensor) == "1 due, 1 successful."
        feed = store.get("umbrella")
        baseline = store.position(feed)
        assert baseline and not (await server.list_events("umbrella")).events
        make_due()
        assert await tick(sensor) == "1 due, 0 successful."
        assert store.position(feed) == baseline
        for period in forecast.periods:
            period.shortForecast = "Rain Showers"
        make_due()
        assert await tick(sensor) == "1 due, 1 successful."
        [event] = (await server.list_events("umbrella")).events
        assert event.data.type == "rain.forecast"
        assert event.data.payload["date"] == store.position(feed)
        await server.update_feed("umbrella", config={"every": "2h"})
        await wait_due(store, "umbrella", datetime.now(UTC).timestamp() + 7300)
    restarted = Croncierge(path, scheduler="dagster")
    async with Client(restarted):
        make_due()
        await wait_due(store, "umbrella")
        assert await tick(sensor) == "1 due, 1 successful."
        assert (await restarted.list_events("umbrella")).events == [event]


async def test_rain_discovery_and_operator_disable(tmp_path):
    path = tmp_path / "feeds.db"
    server = Croncierge(path)
    details = await server.create_feed("park", type="rain", config=SEATTLE)
    assert details.config == {
        **SEATTLE,
        "threshold": 50,
        "day": "tomorrow",
        "every": "1h",
    }
    assert set(details.events) == {"rain.forecast"}
    for patch in (
        {"latitude": 91},
        {"longitude": True},
        {"threshold": 101},
        {"day": "week"},
        {"url": "https://example.com"},
    ):
        with pytest.raises(ValueError):
            await server.update_feed("park", config=patch)
    disabled = Croncierge(path, catalog=False)
    assert "rain" not in {kind.type for kind in await disabled.list_feed_types()}
    assert (await disabled.get_feed("park")).status == "unavailable"
    with pytest.raises(ValueError, match="reserved"):
        Croncierge(path, catalog=False, feed_types=[weather.rain])
