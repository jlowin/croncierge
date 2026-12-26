"""Form-driven USGS and Statuspage polling, using only local snapshots."""

from datetime import UTC, datetime

import httpx2
import pytest
from fastmcp import Client

from croncierge import Croncierge, Feed, available_feeds, catalog, get_feed
from croncierge.definitions import Definition

NOW = datetime(2026, 12, 25, tzinfo=UTC)


async def test_public_forms_are_offline_and_operator_controlled(tmp_path, monkeypatch):
    def offline():
        pytest.fail("Discovery and preview must not open an HTTP client")

    monkeypatch.setattr(catalog, "_client", offline)
    server = Croncierge(tmp_path / "forms.db")
    async with Client(server) as client:
        tools = {tool.name: tool.input_schema for tool in await client.list_tools()}
        services = tools["create_incident_feed"]["properties"]["service"]["enum"]
        assert {"status/" + service for service in services} == {
            item.id for item in available_feeds() if item.id.startswith("status/")
        }
        magnitude = tools["create_earthquake_feed"]["properties"]["min_magnitude"]
        assert (
            magnitude["minimum"],
            magnitude["maximum"],
            magnitude["multipleOf"],
            magnitude["default"],
        ) == (0, 10, 0.1, 4.5)
        for tool, config in [
            ("create_incident_feed", {"service": "github"}),
            ("create_earthquake_feed", {}),
        ]:
            result = await client.call_tool(
                tool, {"name": "example", **config, "preview": True}
            )
            assert result.data.config["every"] == "2m"
        assert not await server.list_feeds()
    disabled = Croncierge(tmp_path / "disabled.db", catalog=False)
    assert {"incidents", "earthquake"}.isdisjoint(
        item.type for item in await disabled.list_feed_types()
    )
    for kind, config in [("earthquake", {}), ("incidents", {"service": "github"})]:
        with pytest.raises(ValueError, match="Unknown feed type"):
            await disabled.create_feed("blocked", type=kind, config=config)


@pytest.mark.parametrize(
    "value", [None, False, -0.1, 10.1, 4.51, "4.5", float("nan"), float("inf")]
)
def test_invalid_magnitude(value):
    with pytest.raises(ValueError):
        Definition.create(
            "bad", type="earthquake", config={"min_magnitude": value}, now=NOW
        )


@pytest.mark.parametrize(
    "source",
    [
        "earthquakes/-1",
        "earthquakes/10.1",
        "earthquakes/1.23",
        "earthquakes/1e0",
        "earthquakes/4.5/other",
        "status/https://example.org",
    ],
)
def test_invalid_catalog_source(source):
    with pytest.raises(ValueError):
        get_feed(source)


@pytest.mark.parametrize(
    ("kind", "target", "legacy", "new_target"),
    [
        ("incidents", {"service": "github"}, "status/github", {"service": "vercel"}),
        ("earthquake", {"min_magnitude": 4.5}, "earthquakes/4.5", {"min_magnitude": 5}),
    ],
)
async def test_legacy_duplicate_and_cursor_semantics(
    tmp_path, kind, target, legacy, new_target
):
    path = tmp_path / "db"
    server = Croncierge(path)
    await server.create_feed("watch", type=kind, config=target)
    store = server._broker.store
    assert store.record(store.get("watch"), {}, previous=None, position="one", now=NOW)
    with pytest.raises(ValueError, match="watch"):
        await server.create_feed("old", type="catalog", config={"source": legacy})
    await server.update_feed("watch", config={"every": "3d"})
    await server.create_feed("old", type="catalog", config={"source": legacy})
    server = Croncierge(path)
    store = server._broker.store
    assert store.position(store.get("watch")) == "one"
    assert {entry.every_seconds for entry in await server.list_catalog(legacy)} == {
        120,
        259200,
    }
    await server.update_feed("watch", config=new_target)
    assert store.position(store.get("watch")) is None


@pytest.mark.parametrize(
    ("threshold", "summary"), [(0, "all"), (2.5, "all"), (5, "4.5"), (10, "4.5")]
)
async def test_threshold_baseline_null_magnitudes_and_revisions(
    tmp_path, monkeypatch, threshold, summary
):
    reports = iter(
        [[None, threshold - 0.1], [threshold, None], [threshold + 0.1, threshold]]
    )

    def send(request):
        assert (
            str(request.url)
            == f"https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/{summary}_day.geojson"
        )
        values = next(reports)
        return httpx2.Response(
            200,
            json={
                "type": "FeatureCollection",
                "metadata": {"generated": next(serial), "count": len(values)},
                "features": [
                    {
                        "id": str(i),
                        "properties": {"mag": value, "place": None, "time": 1000},
                    }
                    for i, value in enumerate(values)
                ],
            },
        )

    serial = iter(range(1, 4))
    monkeypatch.setattr(
        catalog,
        "_client",
        lambda: httpx2.AsyncClient(transport=httpx2.MockTransport(send)),
    )
    server = Croncierge(tmp_path / "quakes.db", scheduler="local")
    await server.create_feed(
        "quakes", type="earthquake", config={"min_magnitude": threshold, "every": "1m"}
    )
    source = server._broker.producer(server._broker.store.get("quakes"))
    assert isinstance(source, Feed) and source.every == 60
    assert source.source_id == f"earthquakes/{threshold:.1f}"
    baseline = await source.read(None)
    assert baseline and not baseline.events
    first = await source.read(baseline.cursor)
    assert first and list(first.events) == ["0"]
    second = await source.read(first.cursor)
    assert second and list(second.events) == ["1"]


async def test_status_service_is_fixed_and_scoped(tmp_path, monkeypatch):
    def send(request):
        assert str(request.url) == "https://www.githubstatus.com/api/v2/incidents.json"
        return httpx2.Response(200, json={"incidents": []})

    monkeypatch.setattr(
        catalog,
        "_client",
        lambda: httpx2.AsyncClient(transport=httpx2.MockTransport(send)),
    )
    server = Croncierge(tmp_path / "status.db", scheduler="local")
    with pytest.raises(ValueError, match="incident feed schema"):
        await server.create_feed(
            "watch", type="incidents", config={"service": "https://example.org"}
        )
    await server.create_feed(
        "watch", type="incidents", config={"service": "github", "every": "10m"}
    )
    source = server._broker.producer(server._broker.store.get("watch"))
    assert isinstance(source, Feed) and source.every == 600
    baseline = await source.read(None)
    assert baseline and not baseline.events
