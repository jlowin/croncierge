"""Exercise catalog readers using replayable upstream responses."""

import asyncio
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import urlsplit

import httpx2
import pytest
from fastmcp import Client

from croncierge import Croncierge, _http, catalog, get_feed


def mock_source(monkeypatch, url, responses):
    remaining = iter(responses)

    def respond(request):
        assert request.method == "GET"
        assert str(request.url) == url
        assert "Authorization" not in request.headers
        etag, outcome = next(remaining)
        assert request.headers.get("If-None-Match") == etag
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    monkeypatch.setattr(
        catalog,
        "_client",
        lambda: httpx2.AsyncClient(transport=httpx2.MockTransport(respond)),
    )


def snapshot(etag, value):
    return httpx2.Response(200, headers={"ETag": etag}, json=value)


def gh_release(key, day, *, prerelease=False, draft=False):
    return {
        "id": key,
        "tag_name": f"1.2.{key}",
        "name": f"Release {key}",
        "published_at": None if draft else f"2026-12-{day:02d}T12:00:00Z",
        "html_url": f"https://github.com/astral-sh/uv/releases/tag/1.2.{key}",
        "draft": draft,
        "prerelease": prerelease,
        "body": "Raw notes must stay upstream",
    }


async def test_github_filters_orders_and_does_not_reemit_reappearing_releases(
    monkeypatch,
):
    seed, early, late = gh_release(1, 20), gh_release(2, 21), gh_release(3, 22)
    mock_source(
        monkeypatch,
        "https://api.github.com/repos/astral-sh/uv/releases?per_page=15",
        [
            (None, snapshot('"one"', [seed])),
            (
                '"one"',
                snapshot(
                    '"two"',
                    [
                        late,
                        seed,
                        early,
                        early,
                        gh_release(4, 23, prerelease=True),
                        gh_release(5, 23, draft=True),
                    ],
                ),
            ),
            ('"two"', snapshot('"three"', [])),
            ('"three"', snapshot('"four"', [early, late])),
        ],
    )
    source = get_feed("github/astral-sh/uv")
    baseline = await source.read(None)
    assert baseline is not None and not baseline.events

    change = await source.read(baseline.cursor)
    assert change is not None
    assert list(change.events) == ["2", "3"]
    [first, _] = change.events.values()
    assert isinstance(first, catalog.FeedUpdate)
    assert first.feed == source.name and first.kind == "release"
    assert first.occurred_at == datetime(2026, 12, 21, 12, tzinfo=UTC)
    assert first.details["tag"] == "1.2.2"
    assert "Raw notes" not in first.model_dump_json()

    empty = await source.read(change.cursor)
    assert empty is not None and not empty.events
    repeated = await source.read(empty.cursor)
    assert repeated is not None and not repeated.events


async def test_github_rolling_window_keeps_latest_time_through_deletion(monkeypatch):
    window = [gh_release(key, key - 1) for key in range(22, 7, -1)]
    older = gh_release(7, 6)
    tied = gh_release(3, 21)
    delayed = gh_release(2, 22)
    mock_source(
        monkeypatch,
        "https://api.github.com/repos/astral-sh/uv/releases?per_page=15",
        [
            (None, snapshot('"baseline"', window)),
            ('"baseline"', snapshot('"deleted"', [*window[1:], older])),
            ('"deleted"', snapshot('"empty"', [])),
            (
                '"empty"',
                snapshot('"new"', [delayed, tied, window[0], gh_release(6, 5)]),
            ),
        ],
    )
    source = get_feed("github/astral-sh/uv")
    baseline = await source.read(None)
    assert baseline is not None and not baseline.events
    replaced = await source.read(baseline.cursor)
    assert replaced is not None and not replaced.events
    empty = await source.read(replaced.cursor)
    assert empty is not None and not empty.events
    changed = await source.read(empty.cursor)
    assert changed is not None and list(changed.events) == ["3", "2"]


async def test_public_feed_retries_at_cadence_or_upstream_deadline(monkeypatch):
    source = get_feed("github/astral-sh/uv")
    cadence = source.every
    now = datetime(2026, 12, 20, tzinfo=UTC)
    sleep = AsyncMock()
    monkeypatch.setattr(
        _http, "asyncio", SimpleNamespace(timeout=asyncio.timeout, sleep=sleep)
    )
    monkeypatch.setattr(_http, "time", SimpleNamespace(time=now.timestamp))
    mock_source(
        monkeypatch,
        "https://api.github.com/repos/astral-sh/uv/releases?per_page=15",
        [
            (None, snapshot('"good"', [gh_release(1, 19)])),
            ('"good"', httpx2.Response(503)),
            ('"good"', httpx2.Response(429, headers={"Retry-After": "1"})),
            (
                '"good"',
                httpx2.Response(429, headers={"Retry-After": str(int(cadence) + 10)}),
            ),
            (
                '"good"',
                httpx2.Response(
                    429,
                    headers={
                        "Retry-After": format_datetime(
                            now + timedelta(seconds=cadence + 20), usegmt=True
                        )
                    },
                ),
            ),
            (
                '"good"',
                httpx2.Response(
                    403,
                    headers={
                        "X-RateLimit-Remaining": "0",
                        "X-RateLimit-Reset": str(int(now.timestamp() + cadence + 30)),
                    },
                ),
            ),
            ('"good"', snapshot('"recovered"', [gh_release(2, 20)])),
        ],
    )
    baseline = await source.read(None)
    assert baseline is not None
    recovered = await source._next_batch(baseline.cursor)
    assert recovered is not None and list(recovered.events) == ["2"]
    assert [call.args[0] for call in sleep.await_args_list] == [
        cadence,
        cadence,
        cadence + 10,
        cadence + 20,
        cadence + 30,
    ]


async def test_github_failures_retry_with_last_good_cursor(monkeypatch):
    old = gh_release(1, 19)
    new = gh_release(2, 20)
    mock_source(
        monkeypatch,
        "https://api.github.com/repos/astral-sh/uv/releases?per_page=15",
        [
            (None, snapshot('"base"', [old])),
            ('"base"', snapshot('"invalid"', {"error": "not a release array"})),
            ('"base"', httpx2.ReadError("connection interrupted")),
            ('"base"', httpx2.Response(200, content=b"x" * (4 * 1024 * 1024 + 1))),
            (
                '"base"',
                httpx2.Response(
                    302, headers={"Location": "https://untrusted.example/"}
                ),
            ),
            ('"base"', httpx2.Response(304)),
            ('"base"', snapshot('"good"', [new, old])),
        ],
    )
    source = get_feed("github/astral-sh/uv")
    baseline = await source.read(None)
    assert baseline is not None
    with pytest.raises(ValueError):
        await source.read(baseline.cursor)
    with pytest.raises(httpx2.ReadError):
        await source.read(baseline.cursor)
    with pytest.raises(ValueError, match="response exceeds"):
        await source.read(baseline.cursor)
    with pytest.raises(httpx2.HTTPStatusError, match="302"):
        await source.read(baseline.cursor)
    assert await source.read(baseline.cursor) is None
    good = await source.read(baseline.cursor)
    assert good is not None and list(good.events) == ["2"]


def incident_update(key, day, status, *, hour=11):
    return {
        "id": key,
        "status": status,
        "created_at": f"2026-12-{day}T{hour:02d}:00:00Z",
        "updated_at": f"2026-12-{day}T{hour:02d}:30:00Z",
        "display_at": f"2026-12-{day}T{hour:02d}:00:00Z",
        "body": "Sensitive or irrelevant detail from upstream",
    }


def incidents(*updates):
    return {
        "page": {"id": "github", "url": "https://untrusted.example/"},
        "incidents": [
            {
                "id": "outage",
                "name": "API errors",
                "shortlink": "https://untrusted.example/outage",
                "status": updates[0]["status"],
                "created_at": "2026-12-20T11:00:00Z",
                "updated_at": updates[0]["updated_at"],
                "impact": "major",
                "incident_updates": updates,
            }
        ],
    }


async def test_status_uses_independent_update_ids_and_keeps_raw_text_out(monkeypatch):
    opened = incident_update("start", "20", "investigating")
    resolution = incident_update("close", "21", "resolved")
    monitor = incident_update("monitor", "20", "monitoring", hour=13)
    mock_source(
        monkeypatch,
        "https://www.githubstatus.com/api/v2/incidents.json",
        [
            (None, snapshot('"base"', incidents(opened))),
            (
                '"base"',
                snapshot('"next"', incidents(resolution, opened, monitor, monitor)),
            ),
        ],
    )
    source = get_feed("status/github")
    baseline = await source.read(None)
    assert baseline is not None and not baseline.events

    change = await source.read(baseline.cursor)
    assert change is not None and list(change.events) == [
        "outage:monitor",
        "outage:close",
    ]
    [first, last] = change.events.values()
    assert isinstance(first, catalog.FeedUpdate) and isinstance(
        last, catalog.FeedUpdate
    )
    assert first.kind == "monitoring" and last.kind == "resolved"
    assert urlsplit(str(last.url)).hostname == "www.githubstatus.com"
    assert "Sensitive or irrelevant" not in last.model_dump_json()


def feature(key, time, magnitude):
    return {
        "type": "Feature",
        "id": key,
        "properties": {
            "mag": magnitude,
            "place": "Near a fictional test location",
            "time": time,
            "updated": time + 1000,
            "url": f"https://earthquake.usgs.gov/earthquakes/eventpage/{key}",
        },
        "geometry": {"type": "Point", "coordinates": [0, 0, 5]},
    }


async def test_usgs_valid_empty_baseline_ordering_milliseconds_and_identity_dedup(
    monkeypatch,
):
    start = 1_798_080_000_000
    early = feature("us-first", start + 1203, 4.8)
    late = feature("us-later", start + 3200, 5.3)

    def collection(generated, *items):
        return {
            "type": "FeatureCollection",
            "metadata": {"generated": generated, "count": len(items)},
            "features": items,
        }

    malformed = collection(start + 3500, early)
    malformed["metadata"]["count"] = 2
    mock_source(
        monkeypatch,
        "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/4.5_day.geojson",
        [
            (None, httpx2.Response(200, json=collection(start))),
            (None, httpx2.Response(200, json=malformed)),
            (None, httpx2.Response(200, json=collection(start - 1000, early))),
            (None, httpx2.Response(200, json=collection(start + 4000, late, early))),
            (
                None,
                httpx2.Response(
                    200,
                    json=collection(
                        start + 5000, feature("us-first", start + 1203, 4.9)
                    ),
                ),
            ),
        ],
    )
    source = get_feed("earthquakes/4.5")
    baseline = await source.read(None)
    assert baseline is not None and not baseline.events
    with pytest.raises(ValueError, match="Incomplete USGS"):
        await source.read(baseline.cursor)
    assert await source.read(baseline.cursor) is None
    changed = await source.read(baseline.cursor)
    assert changed is not None
    assert list(changed.events) == ["us-first", "us-later"]
    first = changed.events["us-first"]
    assert isinstance(first, catalog.FeedUpdate)
    assert first.kind == "earthquake"
    assert first.occurred_at == datetime.fromtimestamp((start + 1203) / 1000, tz=UTC)
    revision = await source.read(changed.cursor)
    assert revision is None or not revision.events


async def test_pypi_catalog_is_project_specific(monkeypatch):
    def index(serial, *versions):
        return {
            "name": "pydantic",
            "meta": {"_last-serial": serial, "api-version": "1.4"},
            "files": [
                {
                    "filename": f"pydantic-{version}.tar.gz",
                    "upload-time": "2026-12-20T11:00:00Z",
                    "yanked": False,
                }
                for version in versions
            ],
        }

    mock_source(
        monkeypatch,
        "https://pypi.org/simple/pydantic/",
        [
            (None, snapshot('"one"', index(1, "2.12.0"))),
            ('"one"', snapshot('"wrong"', {**index(2, "2.12.1"), "name": "other"})),
            ('"one"', snapshot('"two"', index(2, "2.12.0", "2.12.1", "3.0.0rc1"))),
        ],
    )
    source = get_feed("pypi/pydantic")
    baseline = await source.read(None)
    assert baseline is not None and not baseline.events
    with pytest.raises(ValueError, match="different project"):
        await source.read(baseline.cursor)
    changed = await source.read(baseline.cursor)
    assert changed is not None and list(changed.events) == ["2.12.1"]
    [release] = changed.events.values()
    assert isinstance(release, catalog.FeedUpdate)
    assert str(release.url) == "https://pypi.org/project/pydantic/2.12.1/"


async def test_catalog_check_reports_retry_and_recovers_without_emitting_baseline(
    tmp_path, monkeypatch
):
    source_id = "github/astral-sh/uv"
    private_error = "private upstream failure detail"
    retry_started = asyncio.Event()
    retry_allowed = asyncio.Event()

    async def wait_before_retry(delay):
        assert delay == get_feed(source_id).every
        retry_started.set()
        await retry_allowed.wait()

    monkeypatch.setattr(
        _http,
        "asyncio",
        SimpleNamespace(timeout=asyncio.timeout, sleep=wait_before_retry),
    )
    mock_source(
        monkeypatch,
        "https://api.github.com/repos/astral-sh/uv/releases?per_page=15",
        [
            (None, httpx2.ReadError(private_error)),
            (None, snapshot('"baseline"', [gh_release(1, 19)])),
        ],
    )

    server = Croncierge(tmp_path / "catalog.db", scheduler="local")
    async with asyncio.timeout(5), Client(server) as host:
        await host.call_tool(
            "create_github_feed",
            {"name": "uv", "repository": "astral-sh/uv"},
        )
        await retry_started.wait()
        retrying = (await host.call_tool("get_feed", {"name": "uv"})).structured_content
        assert retrying is not None
        assert retrying["status"] == "active"
        assert retrying["check"] == {"status": "retrying", "last_success_at": None}
        assert private_error not in str(retrying)

        retry_allowed.set()
        while True:
            recovered = (
                await host.call_tool("get_feed", {"name": "uv"})
            ).structured_content
            assert recovered is not None
            if recovered["check"]["status"] == "ok":
                break

        assert recovered["status"] == "active"
        assert datetime.fromisoformat(recovered["check"]["last_success_at"]).tzinfo
        history = (
            await host.call_tool("list_events", {"feed": "uv"})
        ).structured_content
        assert history is not None and history["events"] == []

        await host.call_tool("update_feed", {"name": "uv", "paused": True})
        paused = (await host.call_tool("get_feed", {"name": "uv"})).structured_content
        assert paused is not None
        assert paused["status"] == "paused"
        assert paused.get("check") is None
