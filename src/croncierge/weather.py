"""US National Weather Service hourly rain forecasts for one local calendar day."""

import re
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from typing import Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from ._http import PublicFeed, client, snapshot
from .catalog import Interval, interval_seconds
from .definitions import FeedType
from .feeds import Batch

_NWS = "https://api.weather.gov"
_HOUR = timedelta(hours=1)


class RainConfig(BaseModel):
    """Notify once per local date when NWS forecasts rain or drizzle at a US location.
    Alert on an initial match. Coordinates are shared with the National Weather Service.
    """

    model_config = ConfigDict(extra="forbid")
    latitude: float = Field(strict=True, ge=-90, le=90, examples=[47.6062])
    longitude: float = Field(strict=True, ge=-180, le=180, examples=[-122.3321])
    day: Literal["today", "tomorrow"] = "tomorrow"
    threshold: int = Field(
        default=50,
        strict=True,
        ge=1,
        le=100,
        description="Minimum hourly precipitation probability (%) during rain or drizzle.",
    )
    every: Interval = "1h"


class RainForecast(BaseModel):
    """Peak hourly precipitation probability among hours explicitly forecasting rain."""

    date: date
    timezone: str
    hour: AwareDatetime
    probability: int
    summary: str


class _Point(BaseModel):
    gridId: str = Field(pattern=r"^[A-Z]{3}$")
    gridX: int = Field(strict=True, ge=0, le=9999)
    gridY: int = Field(strict=True, ge=0, le=9999)
    timeZone: str


class _Probability(BaseModel):
    unitCode: Literal["wmoUnit:percent"]
    value: int = Field(strict=True, ge=0, le=100)


class _Period(BaseModel):
    startTime: AwareDatetime
    endTime: AwareDatetime
    probabilityOfPrecipitation: _Probability
    shortForecast: str = Field(pattern=r"\S", max_length=512)


class _Hourly(BaseModel):
    periods: list[_Period]


def _forecast(
    config: RainConfig,
    zone: ZoneInfo,
    hourly: _Hourly,
    now: datetime,
    cursor: str | None,
) -> Batch | None:
    day = now.astimezone(zone).date() + timedelta(days=config.day == "tomorrow")
    midnight = datetime.combine(day, time.min, zone)
    # Compare absolute hours so both offsets of a repeated 1 AM count separately.
    start = max(
        midnight.astimezone(UTC),
        now.astimezone(UTC).replace(minute=0, second=0, microsecond=0),
    )
    end = (midnight + timedelta(days=1)).astimezone(UTC)
    expected = start
    peak = None
    for period in hourly.periods:
        hour = period.startTime.astimezone(UTC)
        if not start <= hour < end:
            continue
        if hour != expected or period.endTime.astimezone(UTC) != hour + _HOUR:
            raise ValueError("Invalid hourly NWS forecast.")
        expected += _HOUR
        chance = period.probabilityOfPrecipitation.value
        if (
            chance >= config.threshold
            and re.search(r"\b(rain|drizzle)\b", period.shortForecast, re.IGNORECASE)
            and (peak is None or chance > peak.probability)
        ):
            peak = RainForecast(
                date=day,
                timezone=zone.key,
                hour=hour.astimezone(zone),
                probability=chance,
                summary=period.shortForecast,
            )
    if expected != end:
        raise ValueError("Incomplete hourly NWS forecast.")
    # The cursor records the latest date already handled, even after inbox deletion.
    if cursor is None and peak is None:
        return Batch((day - timedelta(days=1)).isoformat())
    if peak is None or (cursor and day <= date.fromisoformat(cursor)):
        return None
    return Batch(day.isoformat(), {day.isoformat(): peak})


@dataclass(frozen=True)
class _Rain(PublicFeed):
    config: RainConfig = field(kw_only=True)

    async def poll(self, cursor: str | None) -> Batch | None:
        config = self.config
        async with client() as http:
            http.headers["User-Agent"] = (
                "Croncierge (https://github.com/jlowin/croncierge)"
            )
            location = f"{config.latitude:.4f},{config.longitude:.4f}"
            point = await snapshot(
                http, f"{_NWS}/points/{location}", None, accept="application/geo+json"
            )
            assert point is not None
            grid = _PointResponse.model_validate_json(point[0]).properties
            try:
                zone = ZoneInfo(grid.timeZone)
            except ZoneInfoNotFoundError:
                raise ValueError("Unknown NWS time zone.") from None
            # Never follow a link from upstream JSON.
            path = f"gridpoints/{grid.gridId}/{grid.gridX},{grid.gridY}/forecast/hourly"
            result = await snapshot(
                http, f"{_NWS}/{path}", None, accept="application/geo+json"
            )
            assert result is not None
        hourly = _HourlyResponse.model_validate_json(result[0]).properties
        return _forecast(config, zone, hourly, datetime.now(UTC), cursor)


class _PointResponse(BaseModel):
    properties: _Point


class _HourlyResponse(BaseModel):
    properties: _Hourly


def _build(config: RainConfig) -> _Rain:
    return _Rain(
        "rain.forecast",
        config=config,
        every=interval_seconds(config.every),
        model=RainForecast,
    )


rain = FeedType("rain", RainConfig, _build, cadence_field="every")
