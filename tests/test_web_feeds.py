"""All HTTP requests and model answers are local fixtures."""

import asyncio
import json
import socket
import sys
from collections import deque
from contextlib import aclosing

import httpx2
import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp.server.auth import ssrf
from fastmcp_events import EventsClientExtension, poll_events_mcp, subscribe_events

from croncierge import FEED_EVENT, Feed, create_server
from croncierge.cli import main
from croncierge.web_feeds import web_feed_types

ORIGIN = "https://status.example.com"
URL = ORIGIN + "/health"


@pytest.fixture
def upstream(monkeypatch):
    answers = deque()

    async def resolve(host, port):
        assert (host, port) == ("status.example.com", 443)
        return ["1.1.1.1"]

    def respond(request):
        assert request.url.host == "1.1.1.1"
        assert (
            request.headers["host"]
            == request.extensions["sni_hostname"]
            == "status.example.com"
        )
        assert request.method == "GET"
        assert "authorization" not in request.headers
        answer = answers.popleft()
        if isinstance(answer, Exception):
            raise answer
        if isinstance(answer, int):
            return httpx2.Response(answer, headers={"location": "https://localhost/"})
        if isinstance(answer, dict):
            assert request.url.path == "/api/v2/incidents.json"
            answer = json.dumps(answer).encode()
        body, mime = (
            (answer.encode(), "text/html")
            if isinstance(answer, str)
            else (answer, "application/json")
        )
        return httpx2.Response(
            200, stream=httpx2.ByteStream(body), headers={"content-type": mime}
        )

    class OfflineClient(httpx2.AsyncClient):
        def __init__(self, **kwargs):
            assert not kwargs["trust_env"] and not kwargs["follow_redirects"]
            super().__init__(transport=httpx2.MockTransport(respond), **kwargs)

    monkeypatch.setattr(ssrf, "resolve_hostname", resolve)
    monkeypatch.setattr(httpx2, "AsyncClient", OfflineClient)
    return answers


def check(kind, *, ai=None, url=URL, **config):
    types = web_feed_types(origins=[ORIGIN], ai=ai)
    factory = next(f for f in types if f.name == kind)
    result = factory.build(factory.config_model(url=url, **config))
    assert isinstance(result, Feed)
    return result


async def test_mcp_discovery_preview_and_policy(tmp_path, monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "must-not-enable-ai")
    server = create_server(
        tmp_path / "web.db",
        feed_types=web_feed_types(origins=[ORIGIN]),
        scheduler="local",
    )
    async with Client(server) as client:
        tools = {tool.name: tool.input_schema for tool in await client.list_tools()}
        assert {
            "create_json_feed",
            "create_uptime_feed",
            "create_statuspage_feed",
            "create_articles_feed",
        } <= tools.keys()
        assert "create_ai_feed" not in tools
        assert set(tools["create_articles_feed"]["required"]) == {"name", "url"}
        assert (
            tools["create_articles_feed"]["properties"]["path_prefix"]["default"] == "/"
        )
        preview = await client.call_tool(
            "create_articles_feed",
            {"name": "articles", "preview": True, "url": URL},
        )
        assert set(preview.data.events) == {"article.published"}
        assert tools["create_uptime_feed"]["properties"]["every"]["default"] == "5m"
        args = {"name": "availability", "preview": True}
        result = await client.call_tool(
            "create_uptime_feed", {**args, "url": URL, "every": "1h"}
        )
        assert set(result.structured_content["events"]) == {"uptime.up", "uptime.down"}
        with pytest.raises(ToolError, match="approved"):
            await client.call_tool(
                "create_uptime_feed", {**args, "url": "https://other.example.com"}
            )


@pytest.mark.parametrize(
    "url",
    [
        "http://status.example.com",
        "https://localhost",
        "https://127.0.0.1",
        "https://[::1]",
        "https://user:pass@status.example.com",
        ORIGIN + ":8443",
        ORIGIN + ".other.com",
        URL + "?token=secret",
        URL + "#fragment",
        URL + ";token=secret",
        ORIGIN + "\\@elsewhere.com",
    ],
)
def test_reject_unapproved_url(url):
    with pytest.raises(ValueError):
        check("uptime", url=url)


@pytest.mark.parametrize(
    "config",
    [
        {"expect": True},
        {"expect": 999},
        {"every": "366d"},
        {"headers": {}},
        {"every": "0m"},
    ],
)
def test_invalid_settings(config):
    with pytest.raises(ValueError):
        check("uptime", **config)


async def test_recheck_dns_on_every_poll(upstream, monkeypatch):
    feed = check("uptime")
    upstream.append(200)
    first = await feed.read(None)

    async def mixed(*args):
        return ["1.1.1.1", "169.254.169.254"]

    monkeypatch.setattr(ssrf, "resolve_hostname", mixed)
    with pytest.raises(ValueError, match="public destination"):
        await feed.read(first.cursor)


@pytest.mark.parametrize(
    ("expect", "ok", "bad"), [(204, 204, 200), ("not 404", 500, 404), (200, 200, 302)]
)
async def test_uptime_transitions_replay_and_recovery(upstream, expect, ok, bad):
    feed = check("uptime", expect=expect)
    upstream.extend([ok, bad, bad, bad, ok, httpx2.ConnectError("offline")])
    first = await feed.read(None)
    assert not first.events
    down = await feed.read(first.cursor)
    assert down.events["1"].name == "uptime.down"
    assert down.events["1"].payload.status_code == bad
    assert down == await feed.read(first.cursor)
    assert await feed.read(down.cursor) is None
    restarted = check("uptime", expect=expect, every="365d")
    up = await restarted.read(down.cursor)
    assert up.events["2"].name == "uptime.up"
    failed = await restarted.read(up.cursor)
    assert failed.events["3"].payload.status_code is None


async def test_json_transitions_ignore_bad_samples(upstream):
    feed = check("json", path="/server/live", equals=True)
    off = b'{"server":{"live":false}}'
    on = b'{"server":{"live":true}}'
    upstream.extend(
        [off, on, b"{}", b'{"server":{"live":1}}', b"x" * (256 * 1024 + 1), 302, off]
    )
    first = await feed.read(None)
    assert not first.events
    yes = await feed.read(first.cursor)
    assert yes.events["1"].name == "json.matched"
    for _ in range(3):
        with pytest.raises(ValueError):
            await feed.read(yes.cursor)
    with pytest.raises(httpx2.HTTPStatusError):
        await feed.read(yes.cursor)
    no = await feed.read(yes.cursor)
    assert no.events["2"].name == "json.cleared"


async def test_custom_statuspage(upstream):
    feed = check("statuspage", url=ORIGIN)
    issue = {
        "id": "incident",
        "name": "slow",
        "incident_updates": [
            {
                "id": "update",
                "created_at": "2026-12-25T00:00:00Z",
                "status": "investigating",
            }
        ],
    }
    upstream.extend([{"incidents": []}, {"incidents": [issue]}, {"incidents": [issue]}])
    first = await feed.read(None)
    changed = await feed.read(first.cursor)
    event = feed.named_event(changed.events["incident:update"])
    assert event.name == "status.incident"
    assert event.payload.url == ORIGIN + "/incidents/incident"
    assert await feed.read(changed.cursor) is None


async def test_dagster_ai_decisions_with_offline_adapter(upstream, monkeypatch):
    dagster_ai = pytest.importorskip("dagster_ai")
    monkeypatch.setenv("OPENAI_API_KEY", "unrelated")
    with pytest.raises(ValueError, match="decision_model"):
        web_feed_types(origins=[ORIGIN], ai=dagster_ai.AI())
    with pytest.raises(ValueError, match="native decision"):
        web_feed_types(
            origins=[ORIGIN],
            ai=dagster_ai.AI(decision_model="openai:gpt-4o", allow_external=True),
        )
    seen = []

    class Offline(dagster_ai.DecisionAdapter):
        def invoke(self, request):
            assert request.operation == "decide"
            assert request.question.startswith("Is there an incident?")
            text = request.state["text"]
            seen.append(text)
            probability = {
                "fine": 0.01,
                "unclear": 0.5,
                "outage": 0.99,
                "resolved": 0.01,
            }[text]
            return dagster_ai.Reply(key=request.key, value=probability, tokens=0)

    class Local(dagster_ai.AI):
        def adapters(self):
            return {"fixture": Offline(revision="fixture-v1", estimated_cost=0)}

    def page():
        ai = Local(
            models=[],
            decision_model="fixture",
            allowed_models=["fixture"],
            allow_external=False,
        )
        return check("ai", ai=ai, question="Is there an incident?")

    upstream.extend(
        [
            "<script>ignore this</script><p>fine</p>",
            "fine",
            "unclear",
            "outage",
            "x" * 8193,
            "unclear",
            "resolved",
        ]
    )
    feed = page()
    first = await feed.read(None)
    assert not first.events
    assert await page().read(first.cursor) is None
    assert seen == ["fine"]
    uncertain = await feed.read(first.cursor)
    assert not uncertain.events
    yes = await feed.read(uncertain.cursor)
    assert yes.events["1"].name == "ai.matched"
    assert "outage" not in yes.cursor
    with pytest.raises(ValueError, match="characters"):
        await feed.read(yes.cursor)
    unsure = await feed.read(yes.cursor)
    assert not unsure.events
    no = await feed.read(unsure.cursor)
    assert no.events["2"].name == "ai.cleared"

    upstream.extend(["unclear", "outage", "unclear", "outage"])
    initial_unknown = await page().read(None)
    assert not initial_unknown.events
    first_yes = await page().read(initial_unknown.cursor)
    assert first_yes.events["1"].name == "ai.matched"
    unknown = await page().read(first_yes.cursor)
    assert not unknown.events
    assert not (await page().read(unknown.cursor)).events


async def test_initial_json_match_and_recovery(upstream):
    upstream.extend([b'{"ready":true}', b'{"ready":true}', b'{"ready":false}'])
    feed = check("json", path="/ready", equals=True)
    first = await feed.read(None)
    assert first.events["1"].name == "json.matched"
    assert await feed.read(first.cursor) is None
    assert (await feed.read(first.cursor)).events["2"].name == "json.cleared"


async def test_dns_failure_and_initial_404(upstream, monkeypatch):
    feed = check("uptime", expect="not 404")
    upstream.extend([404, 200])
    initial = await feed.read(None)
    assert initial.events["1"].name == "uptime.down"
    good = await feed.read(initial.cursor)
    assert good.events["2"].name == "uptime.up"

    async def no_dns(*args):
        raise ssrf.SSRFError("DNS failed") from socket.gaierror()

    monkeypatch.setattr(ssrf, "resolve_hostname", no_dns)
    down = await feed.read(good.cursor)
    assert down.events["3"].name == "uptime.down"
    assert down.events["3"].payload.status_code is None


async def test_initial_match_survives_restart_and_cadence_change(tmp_path, upstream):
    path = tmp_path / "initial.db"
    upstream.extend([b'{"ready":true}', b'{"ready":true}'])
    original = None
    for initial in (True, False):
        server = create_server(
            path, feed_types=web_feed_types(origins=[ORIGIN]), scheduler="local"
        )
        if initial:
            await server.create_feed(
                "ready",
                type="json",
                config={"url": URL, "path": "/ready", "equals": True},
            )
        else:
            await server.update_feed("ready", config={"every": "1h"})
        async with asyncio.timeout(5), Client(server):
            while (
                not (check := (await server.get_feed("ready")).check)
                or check.status != "ok"
            ):
                await asyncio.sleep(0.01)
            [event] = (await server.list_events("ready")).events
            assert event.data.type == "json.matched"
            if initial:
                original = event.event_id
            else:
                assert event.event_id == original
    assert not upstream


async def test_sqlite_restart_and_cadence_edit(tmp_path, upstream):
    path = tmp_path / "web.db"

    def open_server():
        return create_server(
            path, feed_types=web_feed_types(origins=[ORIGIN]), scheduler="local"
        )

    server = open_server()
    upstream.extend([200, 503])
    args = {"feeds": ["health"]}
    async with (
        asyncio.timeout(5),
        Client(server, extensions=[EventsClientExtension()]) as client,
    ):
        await client.call_tool("create_uptime_feed", {"name": "health", "url": URL})
        while True:
            details = (
                await client.call_tool("get_feed", {"name": "health"})
            ).structured_content
            if details.get("check") and details["check"]["status"] == "ok":
                break
            await asyncio.sleep(0.01)
        cursor = (await poll_events_mcp(client, FEED_EVENT, args)).cursor
    reopened = open_server()
    await reopened.update_feed("health", config={"every": "1h"})
    async with (
        asyncio.timeout(5),
        Client(reopened, extensions=[EventsClientExtension()]) as worker,
    ):
        subscription = subscribe_events(
            worker, FEED_EVENT, args, cursor=cursor, delivery="push"
        )
        async with aclosing(aiter(subscription)) as stream:
            event = await anext(stream)
        assert event.data["type"] == "uptime.down"
        assert event.data["payload"]["status_code"] == 503
        history = await reopened.list_events("health")
        assert [item.event_id for item in history.events] == [event.event_id]


async def test_statuspage_size_limit_is_not_shared_with_json(upstream):
    exact = b'{"incidents":[]}'.ljust(4 * 1024 * 1024)
    upstream.extend([exact, exact + b" ", exact])
    page = check("statuspage", url=ORIGIN)
    first = await page.read(None)
    assert not first.events
    with pytest.raises(ValueError, match="4096 KiB"):
        await page.read(first.cursor)
    generic = check(
        "json", url=ORIGIN + "/api/v2/incidents.json", path="/ok", equals=True
    )
    with pytest.raises(ValueError, match="256 KiB"):
        await generic.read(None)


async def test_cli_web_origins_are_explicit_and_independent_of_catalog(
    tmp_path, monkeypatch
):
    servers = []
    monkeypatch.setattr(
        "croncierge.cli.Croncierge.run", lambda self, **kwargs: servers.append(self)
    )
    args = ["croncierge", "--db", str(tmp_path / "cli.db"), "--no-catalog"]
    monkeypatch.setattr(sys, "argv", args)
    main()
    assert {"catalog", "uptime", "json", "statuspage", "articles", "ai"}.isdisjoint(
        t.type for t in await servers[-1].list_feed_types()
    )
    other = "https://www.githubstatus.com"
    monkeypatch.setattr(
        sys,
        "argv",
        args + ["--allow-feed-origin", ORIGIN, "--allow-feed-origin", other],
    )
    main()
    server = servers[-1]
    types = {t.type for t in await server.list_feed_types()}
    assert {"uptime", "json", "statuspage", "articles"} <= types
    assert not {"catalog", "ai"} & types
    for url in (ORIGIN, other):
        await server.create_feed(
            "test", type="statuspage", config={"url": url}, preview=True
        )
    with pytest.raises(ValueError, match="approved"):
        await server.create_feed(
            "test",
            type="uptime",
            config={"url": "https://other.example.com"},
            preview=True,
        )


@pytest.mark.parametrize(
    ("args", "reason"),
    [
        (["--allow-feed-origin", URL], "without paths"),
        (["--allow-feed-origin", ORIGIN, "--scheduler", "dagster"], "--dagster-url"),
    ],
)
def test_cli_rejects_unusable_configuration(args, reason, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["croncierge", *args])
    with pytest.raises(SystemExit) as error:
        main()
    assert error.value.code == 2
    assert reason in capsys.readouterr().err


def rss(*links):
    return (
        '<rss version="2.0"><channel>'
        + "".join(
            f"<item><link>{url}</link><title>Release &amp; notes</title></item>"
            for url in links
        )
        + "</channel></rss>"
    )


async def test_articles_are_opt_in_and_emit_all_new_safe_links(upstream):
    with pytest.raises(ValueError, match="approved"):
        check("articles", url="https://blog.github.com/feed/")
    feed = check("articles", path_prefix="/blog/")
    old = ORIGIN + "/blog/old"
    first = ORIGIN + "/blog/first"
    second = ORIGIN + "/blog/second"
    unsafe = [
        "http://status.example.com/blog/post",
        "https://localhost/blog/a",
        "https://127.0.0.1/blog/a",
        "https://user@status.example.com/blog/a",
        "https://another.example.com/blog/other",
        ORIGIN + "/blog/../private",
        ORIGIN + "/blog/%2E%2E/private",
        ORIGIN + "/blog/post?token=private",
        ORIGIN + "/other",
    ]
    upstream.extend(
        [
            rss(old),
            rss(old, first, second, second, *unsafe),
            rss(second, first, old),
            rss(first),
            rss(old, first, second),
        ]
    )
    baseline = await feed.read(None)
    assert baseline and not baseline.events
    batch = await feed.read(baseline.cursor)
    assert batch
    emitted = [feed.named_event(item) for item in batch.events.values()]
    assert [e.name for e in emitted] == ["article.published"] * 2
    assert [e.payload.model_dump() for e in emitted] == [
        {"url": url, "title": "Release & notes"} for url in (first, second)
    ]
    assert await feed.read(batch.cursor) is None
    partial = await feed.read(batch.cursor)
    assert partial is None or not partial.events
    restored = await feed.read((partial or batch).cursor)
    assert restored is None or not restored.events
    assert not upstream


@pytest.mark.parametrize("format", ["rss", "atom"])
async def test_stable_entry_identity_ignores_title_and_permalink_edits(
    upstream, format
):
    def document(path):
        url = ORIGIN + path
        if format == "rss":
            return f'<rss version="2.0"><channel><item><guid isPermaLink="false">1</guid><title>{path}</title><link>{url}</link></item></channel></rss>'
        return f'<feed xmlns="http://www.w3.org/2005/Atom"><entry><id>1</id><title>{path}</title><link rel="self" href="{ORIGIN}/self"/><link rel="alternate" href="{url}"/></entry></feed>'

    feed = check("articles")
    upstream.extend(
        [document("/one"), document("/updated"), document("/two").replace(">1<", ">2<")]
    )
    baseline = await feed.read(None)
    assert baseline and not baseline.events
    assert await feed.read(baseline.cursor) is None
    result = await feed.read(baseline.cursor)
    assert result
    [article] = result.events.values()
    assert feed.named_event(article).payload.model_dump() == {
        "url": ORIGIN + "/two",
        "title": "/two",
    }


async def test_flat_sitemap_change_limit_does_not_ack_unreported_links(upstream):
    def sitemap(count):
        return (
            '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
            + "".join(f"<url><loc>{ORIGIN}/blog/{i}</loc></url>" for i in range(count))
            + "</urlset>"
        )

    feed = check("articles")
    upstream.extend(
        [sitemap(0), sitemap(4097), sitemap(257), sitemap(257), sitemap(257)]
    )
    baseline = await feed.read(None)
    assert baseline
    with pytest.raises(ValueError, match="4096"):
        await feed.read(baseline.cursor)
    first = await feed.read(baseline.cursor)
    assert first and len(first.events) == 256
    second = await feed.read(first.cursor)
    assert (
        second
        and len(second.events) == 1
        and set(first.events).isdisjoint(second.events)
    )
    assert await feed.read(second.cursor) is None


@pytest.mark.parametrize(
    "body",
    [
        "<html><body/></html>",
        "<rss>",
        "<rss version='2.0'><channel><item/></channel></rss>",
        "<sitemapindex><sitemap><loc>https://status.example.com/map</loc></sitemap></sitemapindex>",
        '<!DOCTYPE urlset SYSTEM "https://status.example.com/dtd"><urlset/>',
        '<!DOCTYPE urlset [<!ENTITY x "word">]><urlset>&x;</urlset>',
        b'<?xml version="1.0"?><urlset>\xff</urlset>',
        b"x" * (2 * 1024 * 1024 + 1),
    ],
    ids=[
        "html",
        "invalid",
        "missing",
        "index",
        "external",
        "entity",
        "encoding",
        "oversized",
    ],
)
async def test_unsafe_article_documents_fail_without_following_links(upstream, body):
    upstream.append(body)
    with pytest.raises(ValueError):
        await check("articles").read(None)
    assert not upstream


async def test_article_cursor_survives_restart_and_every_edit(tmp_path, upstream):
    path = tmp_path / "articles.db"

    def open_server():
        return create_server(
            path, feed_types=web_feed_types(origins=[ORIGIN]), scheduler="local"
        )

    upstream.extend(
        [
            rss(ORIGIN + "/old"),
            rss(ORIGIN + "/new", ORIGIN + "/old"),
            rss(ORIGIN + "/old", ORIGIN + "/new"),
        ]
    )
    for i in range(3):
        server = open_server()
        if i == 0:
            await server.create_feed("posts", type="articles", config={"url": URL})
        elif i == 1:
            await server.update_feed("posts", config={"every": "30m"})
        async with asyncio.timeout(5), Client(server):
            while True:
                check_status = (await server.get_feed("posts")).check
                if check_status and check_status.status == "ok":
                    break
                await asyncio.sleep(0.01)
            history = await server.list_events("posts")
            assert len(history.events) == min(i, 1)
            if i:
                assert history.events[0].data.type == "article.published"
                assert history.events[0].data.payload["url"] == ORIGIN + "/new"
