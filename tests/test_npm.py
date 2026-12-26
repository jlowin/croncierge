"""npm release configuration and registry reads without network access."""

import httpx2
import pytest

from croncierge import Croncierge, get_feed, npm
from croncierge.feeds import Feed


def registry(package, *versions):
    return {
        "name": package,
        "versions": {v: {} for v in versions},
        "time": {v: f"2026-01-{i:02}T00:00:00Z" for i, v in enumerate(versions, 1)},
    }


async def test_scoped_registry_source_uses_public_origin_and_tracks_stable_changes(
    tmp_path, monkeypatch
):
    package = "@scope/news"
    published = ["1.0.0", "2.0.0", "2.1.0-beta.1", "1.1.0", "1.0.1"]
    responses = iter(
        [
            (
                None,
                httpx2.Response(
                    200, json=registry(package, "1.0.0"), headers={"etag": '"first"'}
                ),
            ),
            (
                '"first"',
                httpx2.Response(
                    200, json=registry(package, *published), headers={"etag": '"next"'}
                ),
            ),
            ('"next"', httpx2.Response(304)),
            ('"next"', httpx2.Response(200, json=registry("other", "1.0.0"))),
        ]
    )

    def reply(request):
        assert str(request.url) == "https://registry.npmjs.org/@scope%2Fnews"
        etag, response = next(responses)
        assert request.headers.get("If-None-Match") == etag
        assert not request.headers.get("Authorization")
        return response

    monkeypatch.setattr(
        npm,
        "_client",
        lambda: httpx2.AsyncClient(transport=httpx2.MockTransport(reply)),
    )
    server = Croncierge(tmp_path / "db", scheduler="local")
    details = await server.create_feed("news", type="npm", config={"package": package})
    assert details.config == {"package": package, "every": "10m"}
    assert set(details.events) == {"npm.release"}
    [entry] = await server.list_catalog("npm/@scope/news")
    assert entry.feed == "news" and entry.every_seconds == 600
    broker = server._broker
    source = broker.producer(broker.store.get("news"))
    assert isinstance(source, Feed) and source.every == 600
    initial = await source.read(None)
    assert initial and not initial.events
    updates = await source.read(initial.cursor)
    assert updates is not None
    assert list(updates.events) == ["2.0.0", "1.1.0", "1.0.1"]
    releases = list(updates.events.values())
    assert [getattr(item, "kind", None) for item in releases] == [
        "major",
        "minor",
        "patch",
    ]
    assert isinstance(releases[0], npm.NpmRelease)
    assert releases[0].url == "https://www.npmjs.com/package/@scope/news/v/2.0.0"
    assert await source.read(updates.cursor) is None
    with pytest.raises(ValueError, match="different package"):
        await source.read(updates.cursor)


async def test_scoped_duplicates_across_config_forms(tmp_path):
    server = Croncierge(tmp_path / "db")
    await server.create_feed(
        "fast", type="npm", config={"package": "@scope/news", "every": "1h"}
    )
    with pytest.raises(ValueError, match="@scope/news.*fast"):
        await server.create_feed(
            "copy", type="catalog", config={"source": "npm/@scope/news", "every": "60m"}
        )
    await server.create_feed(
        "slow", type="catalog", config={"source": "npm/@scope/news", "every": "3d"}
    )
    assert len(await server.list_catalog("npm/@scope/news")) == 2
    assert get_feed("npm/typescript", every="5m").every == 300


@pytest.mark.parametrize(
    "name",
    [
        "pkg@2",
        "@scope",
        "../bad",
        "@../a",
        "@scope/..",
        "http://example.org",
        "@x/y/z",
        "@a%2fb",
        "@x/a?b",
        "@x/a#b",
        "Name",
        "a" * 215,
    ],
)
def test_reject_malformed_package_names(name):
    with pytest.raises(ValueError):
        get_feed(f"npm/{name}")
