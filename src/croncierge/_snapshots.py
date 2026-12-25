"""Project public, finite histories onto small, stable change records."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Annotated, Literal
from urllib.parse import quote

from pydantic import AwareDatetime, BaseModel, Field, TypeAdapter

from .feeds import Batch, FeedUpdate
from .models import Topic

Identifier = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_-]{1,100}$")]


class _Position(BaseModel):
    etag: str | None
    seen: list[str]
    generated: int | None = None
    latest: AwareDatetime | None = None


def position(cursor: str | None) -> _Position | None:
    return _Position.model_validate_json(cursor) if cursor is not None else None


def changes(
    previous: _Position | None,
    etag: str | None,
    items: dict[str, FeedUpdate],
    *,
    generated: int | None = None,
    chronological: bool = False,
) -> Batch | None:
    """Baseline quietly, then retain recent identities even if items disappear."""
    if (
        previous
        and previous.generated is not None
        and generated is not None
        and generated <= previous.generated
    ):
        return None
    ordered = sorted(items, key=lambda key: (items[key].occurred_at, key))
    seen = set(previous.seen) if previous else set(ordered)
    # Keep all current items and a bounded tail of those no longer in the window.
    missing = [key for key in previous.seen if key not in items] if previous else []
    # Deletions in a bounded history can expose old releases or incidents.
    # Publication time breaks that ambiguity. Keep distinct IDs tied for latest.
    floor = previous.latest if previous else None
    latest = floor
    if chronological and ordered:
        newest = items[ordered[-1]].occurred_at
        latest = max(floor, newest) if floor else newest
    updated = _Position(
        etag=etag, seen=missing[-1024:] + ordered, generated=generated, latest=latest
    )
    if updated == previous:
        return None
    return Batch(
        updated.model_dump_json(),
        {
            key: items[key]
            for key in ordered
            if key not in seen and (floor is None or items[key].occurred_at >= floor)
        },
    )


class _Release(BaseModel):
    id: int = Field(gt=0, strict=True)
    tag_name: str = Field(min_length=1, max_length=256)
    published_at: AwareDatetime | None
    draft: bool = Field(strict=True)
    prerelease: bool = Field(strict=True)


_RELEASES = TypeAdapter(list[_Release])


def github(feed: str, repo: str, body: bytes) -> dict[str, FeedUpdate]:
    releases = _RELEASES.validate_json(body)
    return {
        str(item.id): FeedUpdate(
            feed=feed,
            kind="release",
            title=f"{repo} {item.tag_name}",
            url=f"https://github.com/{repo}/releases/tag/{quote(item.tag_name, safe='')}",
            occurred_at=item.published_at,
            details={"repository": repo, "tag": item.tag_name, "release_id": item.id},
        )
        for item in releases
        if not item.draft and not item.prerelease and item.published_at is not None
    }


class _Update(BaseModel):
    id: Identifier
    status: Topic
    created_at: AwareDatetime


class _Incident(BaseModel):
    id: Identifier
    name: str = Field(min_length=1, max_length=1024)
    incident_updates: list[_Update]


class _History(BaseModel):
    incidents: list[_Incident]


def incidents(feed: str, origin: str, body: bytes) -> dict[str, FeedUpdate]:
    # A single response may include both an investigation and its resolution.
    # Only emit explicit updates. A disappearing incident is not a resolution.
    history = _History.model_validate_json(body)
    return {
        f"{incident.id}:{update.id}": FeedUpdate(
            feed=feed,
            kind=update.status,
            title=incident.name,
            url=f"{origin}/incidents/{incident.id}",
            occurred_at=update.created_at,
            details={"incident_id": incident.id, "update_id": update.id},
        )
        for incident in history.incidents
        for update in incident.incident_updates
    }


class _Properties(BaseModel):
    time: int = Field(strict=True, ge=0, lt=253402300800000)
    mag: float | None = Field(allow_inf_nan=False, strict=True)
    place: str | None


class _Quake(BaseModel):
    id: Identifier
    properties: _Properties


class _Metadata(BaseModel):
    generated: int = Field(strict=True, ge=0)
    count: int = Field(strict=True, ge=0)


class _Report(BaseModel):
    type: Literal["FeatureCollection"]
    metadata: _Metadata
    features: list[_Quake]


def earthquakes(
    feed: str, body: bytes, min_magnitude: float
) -> tuple[int, dict[str, FeedUpdate]]:
    report = _Report.model_validate_json(body)
    if report.metadata.count != len(report.features):
        raise ValueError("Incomplete USGS earthquake report.")
    return report.metadata.generated, {
        quake.id: FeedUpdate(
            feed=feed,
            kind="earthquake",
            title=f"M{props.mag:g} {props.place or 'earthquake'}",
            url=f"https://earthquake.usgs.gov/earthquakes/eventpage/{quake.id}",
            occurred_at=datetime.fromtimestamp(props.time / 1000, tz=UTC),
            details={"magnitude": props.mag, "place": props.place, "id": quake.id},
        )
        for quake in report.features
        if (props := quake.properties).mag is not None and props.mag >= min_magnitude
    }
