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
        tmp_path / "web.db", feed_types=web_feed_types(origins=[ORIGIN])
    )
    async with Client(server) as client:
        types = {
            item.type: item.config_schema
            for item in (await client.call_tool("list_feed_types")).data
        }
        assert {"json", "uptime", "statuspage"} <= types.keys()
        assert "ai" not in types
        assert types["uptime"]["properties"]["every"]["default"] == "5m"
        args = {"type": "uptime", "name": "availability", "preview": True}
        result = await client.call_tool(
            "create_feed", {**args, "config": {"url": URL, "every": "1h"}}
        )
        assert set(result.structured_content["events"]) == {"uptime.up", "uptime.down"}
        with pytest.raises(ToolError, match="approved"):
            await client.call_tool(
                "create_feed", {**args, "config": {"url": "https://other.example.com"}}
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


async def test_dns_failure_and_initial_404(upstream, monkeypatch):
    feed = check("uptime", expect="not 404")
    upstream.extend([404, 200])
    initial = await feed.read(None)
    assert not initial.events
    good = await feed.read(initial.cursor)
    assert good.events["1"].name == "uptime.up"

    async def no_dns(*args):
        raise ssrf.SSRFError("DNS failed") from socket.gaierror()

    monkeypatch.setattr(ssrf, "resolve_hostname", no_dns)
    down = await feed.read(good.cursor)
    assert down.events["2"].name == "uptime.down"
    assert down.events["2"].payload.status_code is None


async def test_sqlite_restart_and_cadence_edit(tmp_path, upstream):
    path = tmp_path / "web.db"

    def open_server():
        return create_server(path, feed_types=web_feed_types(origins=[ORIGIN]))

    server = open_server()
    upstream.extend([200, 503])
    args = {"feeds": ["health"]}
    async with (
        asyncio.timeout(5),
        Client(server, extensions=[EventsClientExtension()]) as client,
    ):
        await client.call_tool(
            "create_feed", {"name": "health", "type": "uptime", "config": {"url": URL}}
        )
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
    assert {"catalog", "uptime", "json", "statuspage", "ai"}.isdisjoint(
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
    assert {"uptime", "json", "statuspage"} <= types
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
        (["--allow-feed-origin", ORIGIN, "--scheduler", "dagster"], "feed_sensor"),
    ],
)
def test_cli_rejects_unusable_configuration(args, reason, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["croncierge", *args])
    with pytest.raises(SystemExit) as error:
        main()
    assert error.value.code == 2
    assert reason in capsys.readouterr().err
