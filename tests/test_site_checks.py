"""All HTTP requests and model answers are local fixtures."""

import asyncio
import gzip
import json
import socket
import sys
from collections import deque
from contextlib import aclosing
from importlib import import_module
from typing import Any

import httpx2
import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp.server.auth import ssrf
from fastmcp_events import EventsClientExtension, poll_events_mcp, subscribe_events
from support import build_server

from croncierge import (
    AgentMonitors,
    CodeMonitors,
    DecisionMonitors,
    Monitor,
    MonitorError,
)
from croncierge.cli import main
from croncierge.decision_monitors import decision_monitor_type
from croncierge.monitor_plugins import LIMITS, worker_types
from croncierge.site_checks import site_check_types

ORIGIN = "https://status.example.com"
URL = ORIGIN + "/health"


@pytest.fixture
def upstream(monkeypatch):
    answers = deque()

    async def resolve(host, port):
        assert host.endswith(".example.com") and port in {443, 8443}
        return ["1.1.1.1"]

    def respond(request):
        assert request.url.host == "1.1.1.1"
        host, _, port = request.headers["host"].partition(":")
        assert host == request.extensions["sni_hostname"]
        assert request.url.port == (int(port) if port else None)
        assert request.method == "GET"
        assert "authorization" not in request.headers
        answer = answers.popleft()
        if isinstance(answer, Exception):
            raise answer
        if isinstance(answer, httpx2.Response):
            return answer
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
    if kind == "decision":
        factory = decision_monitor_type(ai)
    else:
        types = site_check_types(sites=[ORIGIN])
        factory = next(f for f in types if f.name == kind)
    result = factory.build(factory.config_model(url=url, **config))
    assert isinstance(result, Monitor)
    return result


async def test_mcp_discovery_preview_and_policy(tmp_path, monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "must-not-enable-ai")
    server = build_server(
        tmp_path / "web.db",
        types=site_check_types(sites=[ORIGIN]),
        scheduler="local",
    )
    async with Client(server) as client:
        tools = {tool.name: tool.input_schema for tool in await client.list_tools()}
        assert {
            "create_json_monitor",
            "create_uptime_monitor",
            "create_statuspage_monitor",
            "create_articles_monitor",
        } <= tools.keys()
        assert set(tools["create_articles_monitor"]["required"]) == {"name", "url"}
        assert (
            tools["create_articles_monitor"]["properties"]["path_prefix"]["default"]
            == "/"
        )
        preview = await client.call_tool(
            "create_articles_monitor",
            {"name": "articles", "preview": True, "url": URL},
        )
        assert set(preview.data["events"]) == {"article.published"}
        assert tools["create_uptime_monitor"]["properties"]["every"]["default"] == "5m"
        args = {"name": "availability", "preview": True}
        result = await client.call_tool(
            "create_uptime_monitor", {**args, "url": URL, "every": "1h"}
        )
        assert set(result.structured_content["events"]) == {"uptime.up", "uptime.down"}
        with pytest.raises(ToolError, match="doesn't allow checks"):
            await client.call_tool(
                "create_uptime_monitor", {**args, "url": "https://other.example.com"}
            )


@pytest.mark.parametrize(
    "url",
    [
        "http://status.example.com",
        "https://localhost",
        "https://127.0.0.1",
        "https://[::1]",
        "https://user:pass@status.example.com",
        ORIGIN + ":0",
        ORIGIN + ":99999",
        ORIGIN + ":8443",
        ORIGIN + ".other.com",
        ORIGIN + "\\@elsewhere.com",
        URL + "\nHost: elsewhere.com",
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
        [off, on, b"{}", b'{"server":{"live":1}}', b"x" * (256 * 1024 + 1), off]
    )
    first = await feed.read(None)
    assert not first.events
    yes = await feed.read(first.cursor)
    assert yes.events["1"].name == "json.matched"
    for _ in range(3):
        with pytest.raises(ValueError):
            await feed.read(yes.cursor)
    no = await feed.read(yes.cursor)
    assert no.events["2"].name == "json.cleared"


@pytest.mark.parametrize(
    ("url", "host", "path"),
    [
        (URL + "?id=1&tag=a%26b", "status.example.com", b"/health?id=1&tag=a%26b"),
        (ORIGIN + ":8443/health", "status.example.com:8443", b"/health"),
        (ORIGIN + ":443/health", "status.example.com", b"/health"),
        (URL + "#top", "status.example.com", b"/health"),
        (ORIGIN + "/wiki/Foo_(bar);v=1", "status.example.com", b"/wiki/Foo_(bar);v=1"),
        (
            "https://b\u00fccher.example.com/\u00fc",
            "xn--bcher-kva.example.com",
            b"/%C3%BC",
        ),
    ],
)
async def test_ordinary_addresses_are_requested_as_written(
    upstream, monkeypatch, url, host, path
):
    sent = []
    stream = httpx2.AsyncClient.stream

    def record(self, method, address, **kwargs):
        sent.append((kwargs["headers"]["Host"], httpx2.URL(address).raw_path))
        return stream(self, method, address, **kwargs)

    monkeypatch.setattr(httpx2.AsyncClient, "stream", record)
    kind = next(each for each in site_check_types() if each.name == "uptime")
    monitor = kind.build(kind.config_model(url=url))
    assert isinstance(monitor, Monitor)
    upstream.append(500)
    assert await monitor.read(None)
    assert sent == [(host, path)]


async def test_articles_and_links_keep_their_query(upstream):
    item = ORIGIN + "/item?id="
    feed = check("articles", path_prefix="/item")
    upstream.extend([rss(item + "1"), rss(item + "1", item + "2")])
    first = await feed.read(None)
    second = await feed.read(first.cursor)
    assert [each.url for each in second.events.values()] == [item + "2"]

    def page(*ids):
        links = "".join(f'<a href="/item?id={n}#top">Item {n}</a>' for n in ids)
        return links + '<a href="/item">All</a>'

    feed = check("decision", url=ORIGIN + "/newest?p=1", links="/item")
    upstream.extend([page(1), page(2, 1)])
    first = await feed.read(None)
    second = await feed.read(first.cursor)
    assert list(second.events) == [item + "2"]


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
    dagster_ai = import_module("dagster_ai")
    monkeypatch.setenv("OPENAI_API_KEY", "unrelated")
    with pytest.raises(ValueError, match="model"):
        check("decision", question="Is there an incident?")
    # Without a client, each monitor names any model Dagster AI accepts.
    chosen = check(
        "decision",
        question="Is there an incident?",
        model="typesafe:jev-latest",
        threshold=0.7,
    )
    assert (chosen.ai.decision_model, chosen.ai.threshold) == (
        "typesafe:jev-latest",
        0.7,
    )
    for model in ("openai:gpt-6-luna", "anthropic:claude-haiku-5-5"):
        assert check("decision", question="Is it?", model=model).ai
    with pytest.raises(ValueError, match="Cannot use this model"):
        check(
            "decision",
            question="Is it?",
            model="cloudflare-decisions:@cf/cloudflare/clairic",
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
        with pytest.raises(ValueError, match="not in allowed_models"):
            check("decision", ai=ai, question="Is it?", model="typesafe:jev-latest")
        return check("decision", ai=ai, question="Is there an incident?")

    upstream.extend(
        [
            "<script>ignore this</script><p>fine</p>",
            "fine",
            "unclear",
            "outage",
            "x" * 40_001,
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
    assert yes.events["1"].name == "monitor.matched"
    assert "outage" not in yes.cursor
    with pytest.raises(
        ValueError, match="40,001 characters of text. The limit is 40,000"
    ):
        await feed.read(yes.cursor)
    unsure = await feed.read(yes.cursor)
    assert not unsure.events
    no = await feed.read(unsure.cursor)
    assert no.events["2"].name == "monitor.cleared"

    upstream.extend(["unclear", "outage", "unclear", "outage"])
    initial_unknown = await page().read(None)
    assert not initial_unknown.events
    first_yes = await page().read(initial_unknown.cursor)
    assert first_yes.events["1"].name == "monitor.matched"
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
    for initial in (True, False):
        server = build_server(
            path, types=site_check_types(sites=[ORIGIN]), scheduler="local"
        )
        if initial:
            await server.get_plugin(CodeMonitors).create_monitor(
                "ready",
                type="json",
                config={"url": URL, "path": "/ready", "equals": True},
            )
        else:
            await server.get_plugin(CodeMonitors).update_monitor(
                "ready", config={"every": "1h"}
            )
        async with asyncio.timeout(5), Client(server):
            while (
                not (
                    check := (
                        await server.get_plugin(CodeMonitors).get_monitor("ready")
                    ).check
                )
                or check.status != "ok"
            ):
                await asyncio.sleep(0.01)
            events = (await server.list_events("code-monitors", "ready")).events
            assert [event.data.type for event in events] == (
                ["json.matched"] if initial else []
            )
    assert not upstream


async def test_sqlite_restart_and_cadence_edit(tmp_path, upstream):
    path = tmp_path / "web.db"

    def open_server():
        return build_server(
            path, types=site_check_types(sites=[ORIGIN]), scheduler="local"
        )

    server = open_server()
    upstream.extend([200, 503])
    args = {"monitors": ["health"]}
    async with (
        asyncio.timeout(5),
        Client(server, extensions=[EventsClientExtension()]) as client,
    ):
        await client.call_tool("create_uptime_monitor", {"name": "health", "url": URL})
        while True:
            details = (
                await client.call_tool("get_code_monitor", {"name": "health"})
            ).structured_content
            if details.get("check") and details["check"]["status"] == "ok":
                break
            await asyncio.sleep(0.01)
        cursor = (await poll_events_mcp(client, "code-monitors", args)).cursor
    reopened = open_server()
    await reopened.get_plugin(CodeMonitors).update_monitor(
        "health", config={"every": "1h"}
    )
    async with (
        asyncio.timeout(5),
        Client(reopened, extensions=[EventsClientExtension()]) as worker,
    ):
        subscription = subscribe_events(
            worker, "code-monitors", args, cursor=cursor, delivery="push"
        )
        async with aclosing(aiter(subscription)) as stream:
            event = await anext(stream)
        assert event.data["type"] == "uptime.down"
        assert event.data["payload"]["status_code"] == 503
        history = await reopened.list_events("code-monitors", "health")
        assert [item.event_id for item in history.events] == [event.event_id]


async def test_statuspage_size_limit_is_not_shared_with_json(upstream):
    exact = b'{"incidents":[]}'.ljust(4 * 1024 * 1024)
    upstream.extend([exact, exact + b" ", exact])
    page = check("statuspage", url=ORIGIN)
    first = await page.read(None)
    assert not first.events
    with pytest.raises(ValueError, match="4,096 KiB"):
        await page.read(first.cursor)
    generic = check(
        "json", url=ORIGIN + "/api/v2/incidents.json", path="/ok", equals=True
    )
    with pytest.raises(ValueError, match="256 KiB"):
        await generic.read(None)


async def test_cli_can_limit_page_checks_to_some_sites(tmp_path, monkeypatch):
    servers = []
    monkeypatch.setattr(
        "croncierge.cli.Croncierge.run", lambda self, **kwargs: servers.append(self)
    )
    other = "https://www.githubstatus.com"
    for sites in ([], ["--site", ORIGIN, "--site", other]):
        args = ["croncierge", "--db", str(tmp_path / "cli.db"), *sites]
        args += ["--enable", "statuspage", "--enable", "uptime"]
        monkeypatch.setattr(sys, "argv", args)
        main()
    anywhere, limited = servers
    for server, url in [
        (anywhere, "https://other.example.com"),
        (limited, ORIGIN),
        (limited, other),
    ]:
        await server.get_plugin(CodeMonitors).create_monitor(
            "test", "statuspage", {"url": url}, preview=True
        )
    elsewhere = {"url": "https://other.example.com"}
    with pytest.raises(ValueError, match="doesn't allow checks"):
        await limited.get_plugin(CodeMonitors).create_monitor(
            "test", "uptime", elsewhere, preview=True
        )


@pytest.mark.parametrize(
    ("args", "reason"),
    [
        (["--site", URL, "--enable", "uptime"], "without paths"),
        (["--site", ORIGIN, "--scheduler", "dagster"], "--dagster-url"),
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
    with pytest.raises(ValueError, match="doesn't allow checks"):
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
        return build_server(
            path, types=site_check_types(sites=[ORIGIN]), scheduler="local"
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
            await server.get_plugin(CodeMonitors).create_monitor(
                "posts", type="articles", config={"url": URL}
            )
        elif i == 1:
            await server.get_plugin(CodeMonitors).update_monitor(
                "posts", config={"every": "30m"}
            )
        async with asyncio.timeout(5), Client(server):
            while True:
                check_status = (
                    await server.get_plugin(CodeMonitors).get_monitor("posts")
                ).check
                if check_status and check_status.status == "ok":
                    break
                await asyncio.sleep(0.01)
            events = (await server.list_events("code-monitors", "posts")).events
            assert [event.data.payload["url"] for event in events] == (
                [ORIGIN + "/new"] if i == 1 else []
            )


BLOG = ORIGIN + "/blog"


def listing(*posts, extra=""):
    cards = "".join(
        f'<a href="/blog/{p}?ref=list"><h2>{p}</h2><p>read</p></a>' for p in posts
    )
    return (
        f'<nav><a href="/about">About</a><a href="/blog/">Blog</a></nav>{cards}{extra}'
    )


@pytest.fixture
def decider():
    dagster_ai = import_module("dagster_ai")
    asked = []

    class Offline(dagster_ai.DecisionAdapter):
        def invoke(self, request):
            text = request.state["text"]
            asked.append(text)
            if "broken-model" in text:
                raise RuntimeError("secret")
            value = 0.5 if "unsure" in text else 0.99 if "fastmcp" in text else 0.01
            return dagster_ai.Reply(key=request.key, value=value, tokens=0)

    class Local(dagster_ai.AI):
        def adapters(self):
            return {"fixture": Offline(revision="fixture-v1", estimated_cost=0)}

    ai = Local(
        models=[],
        decision_model="fixture",
        allowed_models=["fixture"],
        allow_external=False,
    )
    return ai, asked


async def test_decision_reports_each_new_link_once(upstream, decider):
    ai, asked = decider
    feed = check("decision", ai=ai, url=BLOG, links="/blog/")
    offsite = '<a href="https://other.example.com/blog/x">Elsewhere</a>'
    upstream.extend(
        [
            listing("one"),
            listing("two", "one", extra=offsite),
            listing("one", "two"),
            listing("two"),
            listing("two", "one"),
        ]
    )
    first = await feed.read(None)
    assert not first.events
    second = await feed.read(first.cursor)
    [found] = second.events.values()
    assert found.model_dump() == {"url": BLOG + "/two", "title": "two read"}
    assert await feed.read(second.cursor) is None
    # A post that drops off the page and comes back is still old news.
    gone = await feed.read(second.cursor)
    assert gone is None or not gone.events
    back = await feed.read((gone or second).cursor)
    assert back is None or not back.events
    assert not asked


async def test_decision_asks_only_about_new_links(upstream, decider):
    ai, asked = decider
    settings = {"url": BLOG, "links": "/blog/", "question": "Is it about FastMCP?"}
    feed = check("decision", ai=ai, **settings)
    upstream.append(listing("fastmcp-old"))
    first = await feed.read(None)
    assert not first.events and not asked

    upstream.extend([listing("a", "fastmcp-old"), "<p>All about fastmcp</p>"])
    second = await feed.read(first.cursor)
    assert [e.url for e in second.events.values()] == [BLOG + "/a"]

    # A dead link is judged by its title, and "no" or "unsure" is remembered.
    upstream.extend([listing("a", "other"), 404])
    third = await check("decision", ai=ai, **settings).read(second.cursor)
    assert not third.events
    upstream.append(listing("other", "a"))
    count = len(asked)
    assert (await feed.read(third.cursor)) is None or len(asked) == count


async def test_ordinary_language_model_answers(upstream, monkeypatch):
    models = import_module("pydantic_ai.models")
    function = import_module("pydantic_ai.models.function")
    messages = import_module("pydantic_ai.messages")

    def reply(history, info):
        # An ordinary model estimates how likely a yes is.
        call = messages.ToolCallPart(info.output_tools[0].name, {"p_yes": 0.97})
        return messages.ModelResponse(parts=[call])

    infer = models.infer_model
    monkeypatch.setattr(
        models,
        "infer_model",
        lambda model, *args, **kwargs: (
            function.FunctionModel(reply)
            if model == "openai:gpt-6-luna"
            else infer(model, *args, **kwargs)
        ),
    )
    upstream.append("outage")
    feed = check("decision", question="Is it down?", model="openai:gpt-6-luna")
    first = await feed.read(None)
    assert first.events["1"].name == "monitor.matched"


@pytest.mark.parametrize(
    ("model", "key"),
    [
        ("typesafe:jev-latest", "TYPESAFE_API_KEY"),
        ("openai:gpt-6-luna", "OPENAI_API_KEY"),
        ("anthropic:claude-haiku-5-5", "ANTHROPIC_API_KEY"),
    ],
)
async def test_missing_key_is_named(upstream, monkeypatch, model, key):
    monkeypatch.delenv(key, raising=False)
    upstream.append("outage")
    feed = check("decision", question="Is it down?", model=model)
    with pytest.raises(
        MonitorError, match=f"^Dagster AI: decide: {model}: set {key} on"
    ):
        await feed.read(None)


def test_links_alone_need_no_model():
    feed = check("decision", url=BLOG, links="/blog/")
    assert feed.timeout == 60
    with pytest.raises(ValueError, match="Name the model"):
        check("decision", url=BLOG, links="/blog/", question="FastMCP?")


async def test_decision_links_keep_their_place_after_a_failure(upstream, decider):
    ai, _ = decider
    feed = check("decision", ai=ai, url=BLOG, links="/blog/", question="FastMCP?")
    upstream.append(listing("one"))
    first = await feed.read(None)
    upstream.extend([listing("one", "two"), "broken-model"])
    with pytest.raises(MonitorError, match="provider or response failure") as error:
        await feed.read(first.cursor)
    assert "secret" not in str(error.value)
    upstream.extend([listing("one", "two"), "fastmcp"])
    assert len((await feed.read(first.cursor)).events) == 1

    # New links beyond the limit wait for the next check.
    names = [f"fastmcp-{i}" for i in range(7)]
    upstream.extend([listing("one", *names), *["text"] * 5])
    some = await feed.read(first.cursor)
    upstream.extend([listing("one", *names), *["text"] * 2])
    rest = await feed.read(some.cursor)
    assert (len(some.events), len(rest.events)) == (5, 2)

    upstream.append("<div id=app></div>")
    with pytest.raises(MonitorError, match="JavaScript"):
        await feed.read(rest.cursor)


def test_decision_needs_a_question_or_links(decider):
    ai, _ = decider
    with pytest.raises(ValueError, match="question, links, or both"):
        check("decision", ai=ai)


PRIVATE = [
    "10.0.0.8",
    "100.64.0.1",
    "127.0.0.1",
    "169.254.169.254",
    "172.16.0.1",
    "192.168.1.1",
    "0.0.0.0",
    "::1",
    "::ffff:127.0.0.1",
    "fd00::1",
    "fe80::1",
]


@pytest.mark.parametrize("address", PRIVATE)
@pytest.mark.parametrize("public", [[], ["1.1.1.1"]], ids=["only", "mixed"])
async def test_decision_refuses_a_name_that_resolves_inside_the_network(
    upstream, monkeypatch, decider, address, public
):
    ai, asked = decider

    async def inside(*args):
        return [*public, address]

    monkeypatch.setattr(ssrf, "resolve_hostname", inside)
    upstream.append("fastmcp")
    with pytest.raises(ValueError, match="public destination"):
        await check("decision", ai=ai, question="Is it?").read(None)
    # Nothing was requested and nothing reached the model.
    assert len(upstream) == 1 and not asked


def moved(location, status=302):
    return httpx2.Response(status, headers={"location": location})


async def test_decision_follows_redirects_to_public_pages(upstream, decider):
    ai, asked = decider
    monitor = check("decision", ai=ai, question="Is it?")
    upstream.extend(
        [
            moved("/moved?lang=en", 301),
            moved("https://www.example.com/", 308),
            "fastmcp",
        ]
    )
    found = await monitor.read(None)
    assert found.events["1"].payload.url == URL
    assert asked == ["fastmcp"] and not upstream

    upstream.extend(moved(URL) for _ in range(11))
    with pytest.raises(MonitorError, match="too many times"):
        await monitor.read(None)


@pytest.mark.parametrize(
    "location",
    [
        "http://status.example.com/",
        "file:///etc/passwd",
        "https://localhost/",
        "https://169.254.169.254/latest",
    ],
)
async def test_redirect_cannot_leave_the_public_web(
    upstream, monkeypatch, decider, location
):
    ai, asked = decider
    addresses = {"status.example.com": "1.1.1.1", "localhost": "127.0.0.1"}

    async def resolve(host, port):
        return [addresses.get(host, host)]

    monkeypatch.setattr(ssrf, "resolve_hostname", resolve)
    upstream.extend([moved(location), "fastmcp"])
    with pytest.raises(ValueError, match="can't read|public destination"):
        await check("decision", ai=ai, question="Is it?").read(None)
    assert len(upstream) == 1 and not asked


async def test_redirect_stays_within_the_operators_sites(upstream, decider):
    ai, asked = decider
    kind = decision_monitor_type(ai, sites=[ORIGIN])
    monitor = kind.build(kind.config_model(url=URL, question="Is it?"))
    assert isinstance(monitor, Monitor)
    upstream.extend([moved("https://www.example.com/"), "fastmcp"])
    with pytest.raises(MonitorError, match="can't read"):
        await monitor.read(None)
    assert len(upstream) == 1 and not asked


async def test_links_are_found_where_the_page_moved(upstream):
    feed = check("decision", url=BLOG, links="/blog/")
    upstream.append(listing("one"))
    first = await feed.read(None)
    upstream.extend([moved("https://www.example.com/blog"), listing("one", "two")])
    second = await feed.read(first.cursor)
    # The site moved to another host. Only the new post is news.
    assert list(second.events) == ["https://www.example.com/blog/two"]


def compressed(body, encoding="gzip"):
    headers = {"content-type": "text/html", "content-encoding": encoding}
    return httpx2.Response(200, stream=httpx2.ByteStream(body), headers=headers)


async def test_compressed_pages(upstream, decider):
    ai, asked = decider
    monitor = check("decision", ai=ai, question="Is it?")
    upstream.append(compressed(gzip.compress(b"<p>fastmcp</p>")))
    assert (await monitor.read(None)).events
    assert asked == ["fastmcp"]

    upstream.extend(
        [
            compressed(gzip.compress(b" " * 20 * 1024 * 1024)),
            compressed(gzip.compress(b"fastmcp")[:-9]),
            compressed(b"fastmcp", "br"),
        ]
    )
    with pytest.raises(MonitorError, match="larger than 2,048 KiB"):
        await monitor.read(None)
    with pytest.raises(ValueError, match="incomplete"):
        await monitor.read(None)
    with pytest.raises(MonitorError, match="unsupported encoding"):
        await monitor.read(None)


async def test_threshold_is_for_dagster_ai_to_refuse(upstream, decider):
    ai, _ = decider
    upstream.append("fastmcp")
    monitor = check("decision", ai=ai, question="Is it?", threshold=0.6)
    with pytest.raises(MonitorError, match="threshold must tighten"):
        await monitor.read(None)


@pytest.mark.parametrize(
    "url",
    [
        "http://status.example.com",
        "https://localhost",
        "https://printer.local",
        "https://127.0.0.1",
        "https://2130706433",
        "https://[::1]",
        "https://user:pass@status.example.com",
    ],
)
def test_decision_refuses_urls_that_are_not_public(url):
    with pytest.raises(ValueError, match="public HTTPS"):
        check("decision", url=url, question="Is it?", model="typesafe:jev-latest")


def test_sites_limit_what_decision_monitors_read(decider):
    ai, _ = decider
    other = "https://other.example.com/page"
    assert check("decision", ai=ai, url=other, question="Is it?")
    kind = decision_monitor_type(ai, sites=[ORIGIN])
    assert kind.build(kind.config_model(url=URL, question="Is it?"))
    with pytest.raises(ValueError, match="doesn't allow monitors"):
        kind.build(kind.config_model(url=other, question="Is it?"))
    for sites in ([], [URL], ["http://status.example.com"]):
        with pytest.raises(ValueError, match="HTTPS origins"):
            decision_monitor_type(sites=sites)


def test_checks_use_the_operators_limits():
    ai = import_module("dagster_ai").AI(
        decision_model="openai:gpt-6-luna",
        fallbacks={"decide": "typesafe:jev-latest"},
        timeout=600,
        max_tokens=100_000,
    )
    decisions = DecisionMonitors(ai=ai, sites=[ORIGIN], max_page_text=90_000)
    agents = AgentMonitors(ai=ai, min_every="5m", max_turns=50)
    kinds = {**decisions._types, **agents._types}

    def build(name, **config):
        return kinds[name].build(kinds[name].config_model(**config))

    decide = {"question": "Is it?", "model": "typesafe:jev-latest"}
    assert build("decision", url=URL, **decide)
    with pytest.raises(ValueError, match="doesn't allow monitors"):
        build("decision", url="https://other.example.com", **decide)
    monitor = build("decision", url=URL, question="Is it?")
    assert monitor.config.model == "openai:gpt-6-luna"
    assert monitor.ai.fallbacks == {"decide": "typesafe:jev-latest"}
    assert (monitor.limits.page_text, monitor.limits.new_links) == (90_000, 5)
    browse = {"task": "Look", "model": "openai:gpt-4o"}
    agent = build("agent", **browse)
    assert (agent.ai.timeout, agent.ai.max_tokens) == (600, 100_000)
    assert agent.limits == {"max_turns": 50}
    with pytest.raises(ValueError, match="at most every 5m"):
        build("agent", every="1m", **browse)


def test_monitors_keep_the_operators_cache():
    class Cache(import_module("dagster").ConfigurableResource):
        def get_many(self, scope, keys):
            return {}

        def set_many(self, scope, entries):
            pass

    cache = Cache()
    model = "anthropic:claude-haiku-5-5"
    ai = import_module("dagster_ai").AI(cache=cache, allow_external=True)
    decision = check("decision", ai=ai, question="Is it?", model=model)
    kind = AgentMonitors(ai=ai)._types["agent"]
    agent: Any = kind.build(kind.config_model(task="Look", model=model))
    assert decision.ai.cache is cache
    assert agent.ai.cache is cache


def test_external_workers_read_their_limits_from_the_environment(monkeypatch):
    monkeypatch.setenv(LIMITS, json.dumps({"sites": [ORIGIN]}))
    kind = next(each for each in worker_types() if each.name == "uptime")
    assert kind.build(kind.config_model(url=URL))
    with pytest.raises(ValueError, match="doesn't allow checks"):
        kind.build(kind.config_model(url="https://other.example.com"))


async def test_decision_reads_a_long_page_to_the_end(upstream, decider):
    ai, asked = decider
    monitor = check("decision", ai=ai, question="FastMCP?")
    markup = "<div class='card'></div>" * 20_000
    upstream.append(markup + "word " * 7_000 + "fastmcp")
    found = await monitor.read(None)
    assert found.events["1"].name == "monitor.matched"
    assert asked[0].endswith("fastmcp") and len(asked[0]) > 35_000

    upstream.extend(["<script>app()</script>", " " * (2 * 1024 * 1024 + 1)])
    with pytest.raises(MonitorError, match="no text"):
        await monitor.read(None)
    with pytest.raises(MonitorError, match="larger than 2,048 KiB"):
        await monitor.read(None)


async def test_the_operator_sets_how_much_a_decision_monitor_reads(upstream, decider):
    ai, asked = decider
    kind = decision_monitor_type(
        ai, max_page_text=50_000, max_page_bytes=60_000, max_links=3, max_new_links=2
    )

    def build(**config):
        return kind.build(kind.config_model(question="FastMCP?", **config))

    upstream.extend(["x" * 45_000, "x" * 50_001, "x" * 60_001])
    page = build(url=URL)
    await page.read(None)
    assert len(asked.pop()) == 45_000
    with pytest.raises(MonitorError, match="The limit is 50,000"):
        await page.read(None)
    with pytest.raises(MonitorError, match="larger than"):
        await page.read(None)

    links = build(url=BLOG, links="/blog/")
    upstream.append(listing("one"))
    first = await links.read(None)
    upstream.extend([listing("one", "fastmcp-a", "fastmcp-b"), "text", "text"])
    assert len((await links.read(first.cursor)).events) == 2
    upstream.append(listing("one", "two", "three", "four"))
    with pytest.raises(MonitorError, match="more than 3 links"):
        await links.read(first.cursor)
    with pytest.raises(ValueError, match="at least 1"):
        decision_monitor_type(ai, max_links=0)
