"""Run the standalone listener and examples from the Mintlify guides."""

import asyncio
import json
import re
import runpy
import shlex
import sys
from collections import Counter
from contextlib import AsyncExitStack, aclosing, suppress
from datetime import UTC, datetime
from pathlib import Path
from textwrap import dedent
from unittest.mock import AsyncMock

import httpx2
import pytest
from fastmcp import Client
from fastmcp_events import (
    EventOccurrence,
    EventsClientExtension,
    new_webhook_secret,
    poll_events_mcp,
    subscribe_events,
)
from support import next_push, serve

from croncierge import (
    FEED_EVENT,
    AllowedWebhooks,
    available_feeds,
    catalog,
    create_server,
    get_feed,
)
from croncierge._http import PublicFeed
from croncierge.definitions import Definition
from croncierge.events import producer_event
from croncierge.sqlite import SQLiteStore

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
CATALOG_FAMILIES = (
    ("pypi", "pypi", "pypi.release"),
    ("github", "github", "github.release"),
    ("incidents", "status", "status.incident"),
    ("earthquakes", "earthquakes", "usgs.earthquake"),
)


def blocks(path, language):
    pattern = rf"^ *```{language} *([^\n]*)\n(.*?)^ *``` *$"
    return [
        (name, dedent(source))
        for name, source in re.findall(
            pattern, path.read_text(), re.MULTILINE | re.DOTALL
        )
    ]


def arguments(page):
    return [(name, json.loads(body)) for name, body in blocks(DOCS / page, "json")]


def example(tmp_path, page, filename, **replacements):
    source = dict(blocks(DOCS / page, "python"))[filename]
    for original, local in replacements.items():
        assert original in source
        source = source.replace(original, local)
    script = tmp_path / filename
    script.write_text(source, encoding="utf-8")
    return runpy.run_path(str(script))


async def test_tool_reference_examples_work_through_mcp(tmp_path):
    tools = dict(arguments("reference/tools.mdx"))
    async with Client(create_server(tmp_path / "demo.db")) as client:
        assert set(tools) == {tool.name for tool in await client.list_tools()}
        catalog = await client.call_tool("list_catalog", tools["list_catalog"])
        [source] = catalog.structured_content["result"]
        assert source["source"] == "fastmcp" and source["feed"] is None
        types = await client.call_tool("list_feed_types", tools["list_feed_types"])
        assert "clock" in {item["type"] for item in types.structured_content["result"]}
        created = await client.call_tool("create_feed", tools["create_feed"])
        assert created.structured_content["name"] == "review"
        assert len(created.structured_content["upcoming"]) == 1
        listing = await client.call_tool("list_feeds", tools["list_feeds"])
        assert "review" in {
            item["name"] for item in listing.structured_content["result"]
        }
        details = await client.call_tool("get_feed", tools["get_feed"])
        assert "clock.fired" in details.structured_content["events"]
        changed = await client.call_tool("update_feed", tools["update_feed"])
        assert changed.structured_content["status"] == "paused"
        removed = await client.call_tool("delete_feed", tools["delete_feed"])
        assert removed.structured_content["result"] is True


async def test_message_reference_examples_work_through_mcp(tmp_path):
    name = "message.published"
    tools = dict(arguments("reference/tools.mdx"))
    request = tools["publish"]
    documented = EventOccurrence.model_validate(
        dict(arguments("reference/event.mdx"))[name]
    )
    assert documented.name == FEED_EVENT
    async with Client(
        create_server(tmp_path / "agenda.db"), extensions=[EventsClientExtension()]
    ) as client:
        await client.call_tool("create_feed", {"name": request["feed"], "inbox": True})
        filters = {"feeds": [request["feed"]], "types": [name]}
        cursor = (await poll_events_mcp(client, FEED_EVENT, filters)).cursor
        result = await client.call_tool("publish", request)
        [event] = (
            await poll_events_mcp(client, FEED_EVENT, filters, cursor=cursor)
        ).events
        history = await client.call_tool("list_events", tools["list_events"])
        [item] = history.structured_content["events"]
        assert item["event_id"] == event.event_id
        removed = await client.call_tool(
            "delete_event", {**tools["delete_event"], "event_id": event.event_id}
        )
        assert removed.structured_content["result"] is True
        empty = await client.call_tool("list_events", tools["list_events"])
        assert not empty.structured_content["events"]
    receipt = result.structured_content
    assert receipt["event_id"] == event.event_id
    assert datetime.fromisoformat(receipt["timestamp"]) == datetime.fromisoformat(
        event.timestamp
    )
    assert event.name == FEED_EVENT
    assert event.data == documented.data


async def test_inbox_guide_copies_only_future_messages_for_an_offline_receiver(
    tmp_path,
):
    reviews, publish, history, clock, aggregate = arguments("inboxes.mdx")
    server = create_server(tmp_path / "inboxes.db")
    async with Client(server) as sender:
        await sender.call_tool(*reviews)
        before = (await sender.call_tool(*publish)).structured_content
        await sender.call_tool(*clock)
        # Keep the live weekday clock from racing the message-only assertions.
        await sender.call_tool(
            "update_feed", {"name": clock[1]["name"], "paused": True}
        )
        morning = (await sender.call_tool(*aggregate)).structured_content
        assert morning["inbox"] and morning["retention"] is None
        name = morning["name"]
        async with Client(server, extensions=[EventsClientExtension()]) as receiver:
            original = await receiver.call_tool(*history)
            assert original.structured_content["events"] == [before]
            initial = await receiver.call_tool("list_events", {"feed": name})
            assert initial.structured_content["events"] == []
            filters = {"feeds": [name], "types": ["clock.fired"]}
            cursor = (await poll_events_mcp(receiver, FEED_EVENT, filters)).cursor

        assert not receiver.is_connected()
        sent = (await sender.call_tool(*publish)).structured_content
        async with Client(server, extensions=[EventsClientExtension()]) as receiver:
            filtered = await poll_events_mcp(
                receiver, FEED_EVENT, filters, cursor=cursor
            )
            assert filtered.events == []
            received = await receiver.call_tool("list_events", {"feed": name})
            [copy] = received.structured_content["events"]
            assert copy["event_id"] != sent["event_id"]
            assert copy["data"] == {
                **sent["data"],
                "feed": name,
                "source": publish[1]["feed"],
            }
            removed = await receiver.call_tool(
                "delete_event", {"feed": name, "event_id": copy["event_id"]}
            )
            assert removed.data is True
            empty = await receiver.call_tool("list_events", {"feed": name})
            assert empty.structured_content["events"] == []
            originals = await receiver.call_tool(*history)
            assert originals.structured_content["events"] == [before, sent]


def test_calendar_examples_use_the_dates_and_cadence_in_the_guide():
    now = datetime(2028, 6, 12, 12, tzinfo=UTC)
    schedules = []
    for index, (tool, args) in enumerate(arguments("schedules.mdx")):
        assert tool == "create_feed"
        assert args.pop("preview", False) == (index >= 2)
        schedule = Definition.create(now=now, **args).clock
        assert schedule is not None
        schedules.append(schedule)
    assert [s.next_at.hour for s in schedules] == [12, 13, 13, 13]
    assert [s.next_at.minute for s in schedules] == [1, 0, 0, 0]
    assert [t.strftime("%H:%M") for t in schedules[2].preview()] == [
        "09:00",
        "09:10",
        "09:20",
    ]
    assert [t.weekday() for t in schedules[3].preview()] == [0, 1, 2]


def test_documented_event_matches_the_documented_request(tmp_path):
    raw = dict(arguments("reference/event.mdx"))["clock.fired"]
    event = EventOccurrence.model_validate(raw)
    assert event.name == FEED_EVENT
    request = dict(arguments("reference/tools.mdx"))["create_feed"]
    now = datetime(2028, 6, 12, 13, tzinfo=UTC)
    definition = Definition.create(now=now, **request)
    assert definition.clock is not None
    store = SQLiteStore(tmp_path / "clock.db")
    store.create(definition)
    store.tick(definition.clock.next_at)
    [actual] = store.history(definition.name, now=definition.clock.next_at).events
    assert datetime.fromisoformat(event.timestamp) == actual.timestamp
    assert event.data == actual.data.model_dump(mode="json")


def test_public_catalog_lists_exactly_the_builtin_ids():
    readme = (ROOT / "feeds" / "README.md").read_text()
    groups = {"GitHub": "github", "Service incidents": "status", "PyPI": "pypi"}
    documented = [
        identifier
        for identifier in re.findall(r"^\| [^|]+\| `([^`<>]+)`", readme, re.MULTILINE)
        if identifier in {"fastmcp", "earthquakes/4.5"}
    ]
    for title, family in groups.items():
        [line] = [
            part for part in readme.splitlines() if part.startswith(f"**{title}**")
        ]
        documented.extend(f"{family}/{name}" for name in re.findall(r"`([^`]+)`", line))
    assert len(documented) == len(set(documented))
    assert set(documented) == {info.id for info in available_feeds()}


def test_docs_catalog_directory_lists_each_builtin_once():
    directory = (DOCS / "catalog.mdx").read_text()
    declared = []
    available = {info.id for info in available_feeds()}
    for page, prefix, _ in CATALOG_FAMILIES:
        snippet = f"snippets/catalog/{page}.mdx"
        sources = re.findall(r"`([^`\n]+)`", (DOCS / snippet).read_text())
        expected = {source for source in available if source.startswith(f"{prefix}/")}
        if prefix == "pypi":
            expected.add("fastmcp")
        assert Counter(sources) == Counter(expected), snippet
        declared.extend(sources)
        assert snippet in directory
        assert snippet in (DOCS / f"catalog/{page}.mdx").read_text()
    assert Counter(declared) == Counter(available)


@pytest.mark.parametrize(("page", "prefix", "event_type"), CATALOG_FAMILIES)
async def test_docs_catalog_family_examples_work_through_mcp(
    tmp_path, monkeypatch, page, prefix, event_type
):
    monkeypatch.setattr(PublicFeed, "read", AsyncMock(return_value=None))
    examples = dict(arguments(f"catalog/{page}.mdx"))
    request = examples["create_feed"]
    filters = examples[FEED_EVENT]
    source_id = request["config"]["source"]
    assert request["type"] == "catalog"
    assert source_id.startswith(f"{prefix}/") or (
        prefix == "pypi" and source_id == "fastmcp"
    )
    source = next(info for info in available_feeds() if info.id == source_id)
    assert set(filters.get("kinds", ())) <= set(source.kinds)
    async with Client(
        create_server(tmp_path / "catalog.db"), extensions=[EventsClientExtension()]
    ) as client:
        result = await client.call_tool("create_feed", request)
        details = result.structured_content
        assert details is not None
        assert details["config"]["source"] == source.id
        assert set(details["events"]) == {event_type}
        assert filters["feeds"] == [details["name"]]
        assert filters.get("types", [event_type]) == [event_type]
        assert (await poll_events_mcp(client, FEED_EVENT, filters)).events == []


async def test_documented_catalog_event_matches_a_parsed_github_release(monkeypatch):
    documented = EventOccurrence.model_validate(
        dict(arguments("reference/event.mdx"))["github.release"]
    )
    source = get_feed("github/astral-sh/uv")
    release = {
        "id": 487145169,
        "tag_name": "0.14.0",
        "name": "0.14.0",
        "draft": False,
        "prerelease": False,
        "published_at": "2026-12-17T22:59:47Z",
    }
    responses = iter(([], [release]))

    def snapshot(request):
        assert request.method == "GET"
        assert (
            str(request.url)
            == "https://api.github.com/repos/astral-sh/uv/releases?per_page=15"
        )
        return httpx2.Response(200, json=next(responses))

    monkeypatch.setattr(
        catalog,
        "_client",
        lambda: httpx2.AsyncClient(transport=httpx2.MockTransport(snapshot)),
    )
    baseline = await source.read(None)
    assert baseline is not None and not baseline.events
    changes = await source.read(baseline.cursor)
    assert changes is not None
    [update] = changes.events.values()
    definition = Definition.create(
        source.name,
        type="catalog",
        config={"source": source.name},
        now=datetime.now(UTC),
    )
    assert documented.name == FEED_EVENT
    assert documented.data == producer_event(definition, source, update).model_dump(
        mode="json"
    )


@pytest.fixture
async def private_endpoint(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CRONCIERGE_TOKEN", "docs-token")
    server = example(tmp_path, "hosting.mdx", "private_server.py")["server"]
    async with serve(server.http_app()) as (url, _):
        yield url + "/mcp"


async def test_subscriptions_guide_request_and_reply(private_endpoint):
    request, reply = arguments("subscriptions.mdx")

    def client():
        return Client(
            private_endpoint, auth="docs-token", extensions=[EventsClientExtension()]
        )

    async with (
        asyncio.timeout(10),
        client() as caller,
        client() as worker,
        AsyncExitStack() as stack,
        asyncio.TaskGroup() as tasks,
    ):
        await caller.call_tool("create_feed", {"name": "test-requests"})
        await caller.call_tool("create_feed", {"name": "test-results", "inbox": True})
        results, _ = await next_push(
            caller, FEED_EVENT, {"feeds": ["test-results"]}, stack, tasks
        )
        requests, _ = await next_push(
            worker, FEED_EVENT, {"feeds": ["test-requests"]}, stack, tasks
        )
        sent = await caller.call_tool(*request)
        job = await requests
        assert job.event_id == sent.structured_content["event_id"]
        request_id = job.data["payload"]["context"]["request_id"]
        inbox = await caller.call_tool("get_feed", {"name": "test-results"})
        assert inbox.structured_content["retention"] is None
        assert not results.done()

        response = await worker.call_tool(*reply)
        report = await results
        assert report.event_id == response.structured_content["event_id"]
        assert report.event_id != job.event_id
        assert report.data["payload"]["context"]["request_id"] == request_id

    async with client() as returning:
        history = await returning.call_tool("list_events", {"feed": "test-results"})
        assert history.structured_content["events"] == [response.structured_content]


async def test_subscriptions_guide_push_worker(tmp_path, private_endpoint, capsys):
    async with asyncio.timeout(15):
        worker = example(
            tmp_path,
            "subscriptions.mdx",
            "worker.py",
            **{"http://127.0.0.1:8765/mcp": private_endpoint},
        )
        task = asyncio.create_task(worker["listen"]())
        try:
            request = dict(arguments("reference/tools.mdx"))["create_feed"]
            async with Client(private_endpoint, auth="docs-token") as caller:
                await caller.call_tool("create_feed", short_alarm(request))
                record = await first_retained_event(caller, request["name"])
            output = ""
            while not task.done():
                output += capsys.readouterr().out
                if record["event_id"] in output:
                    assert request["config"]["note"] in output
                    assert request["name"] in output
                    assert request["config"]["context"]["package"] in output
                    break
                await asyncio.sleep(0.05)
            else:
                await task
                raise AssertionError("Listener stopped before receiving the callback")
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task


async def first_retained_event(client, feed):
    while True:
        result = await client.call_tool("list_events", {"feed": feed})
        if result.structured_content["events"]:
            [record] = result.structured_content["events"]
            return record
        await asyncio.sleep(0.05)


def short_alarm(request):
    return {**request, "config": {**request["config"], "when": "in 2s"}}


async def test_standalone_listener_receives_documented_schedule(private_endpoint):
    request = dict(arguments("reference/tools.mdx"))["create_feed"]
    listener = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "croncierge.cli",
        "listen",
        request["name"],
        "--url",
        private_endpoint,
        "--once",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    assert listener.stderr is not None
    try:
        async with asyncio.timeout(15):
            while line := await listener.stderr.readline():
                if line.startswith(b"Listening"):
                    break
            else:
                pytest.fail("Listener exited before its push stream was ready")
            async with Client(private_endpoint, auth="docs-token") as caller:
                receipt = await caller.call_tool("create_feed", short_alarm(request))
            raw, errors = await listener.communicate()
            assert listener.returncode == 0, errors.decode()
            event = EventOccurrence.model_validate_json(raw)
            assert event.name == FEED_EVENT
            assert event.data["feed"] == request["name"]
            assert event.data["type"] == "clock.fired"
            payload = event.data["payload"]
            [due] = receipt.structured_content["upcoming"]
            assert datetime.fromisoformat(
                payload["scheduled_for"]
            ) == datetime.fromisoformat(due)
            assert payload["note"] == request["config"]["note"]
            assert payload["context"] == request["config"]["context"]
    finally:
        if listener.returncode is None:
            listener.terminate()
            await listener.wait()


async def test_webhook_receiver_and_subscription_examples(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CRONCIERGE_TOKEN", "docs-token")
    monkeypatch.setenv("RECEIVER_SECRET", new_webhook_secret())
    monkeypatch.delenv("RECEIVER_CURSOR", raising=False)
    receiver = example(tmp_path, "webhooks.mdx", "receiver.py")["app"]
    auth = example(tmp_path, "hosting.mdx", "private_server.py")["auth"]
    async with serve(receiver, tmp_path) as (origin, tls), asyncio.timeout(15):
        hooks = AllowedWebhooks(
            [origin], allow_private_addresses=True, ssl_context=tls, interval=0.1
        )
        scheduler = create_server(tmp_path / "webhooks.db", auth=auth, webhooks=hooks)
        async with serve(scheduler.http_app()) as (url, _):
            endpoint = url + "/mcp"
            subscriber = example(
                tmp_path,
                "webhooks.mdx",
                "subscribe.py",
                **{
                    "http://127.0.0.1:8765/mcp": endpoint,
                    "https://hooks.example.org": origin,
                },
            )
            await subscriber["subscribe"]()
            async with Client(endpoint, auth="docs-token") as caller:
                request = dict(arguments("reference/tools.mdx"))["create_feed"]
                await caller.call_tool("create_feed", short_alarm(request))
                record = await first_retained_event(caller, request["name"])
            while record["event_id"] not in capsys.readouterr().out:
                await asyncio.sleep(0.05)


async def test_wheels_guide_emits_a_new_build_after_its_baseline(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    dist = tmp_path / "dist"
    dist.mkdir()
    (dist / "existing-1.0-py3-none-any.whl").write_bytes(b"existing")
    server = example(tmp_path, "feeds.mdx", "wheels.py")["server"]
    book = SQLiteStore(tmp_path / "wheels.db")

    async with (
        Client(server, extensions=[EventsClientExtension()]) as client,
        asyncio.timeout(10),
    ):
        subscription = subscribe_events(
            client, FEED_EVENT, {"feeds": ["local-wheels"]}, delivery="push"
        )
        async with (
            aclosing(aiter(subscription)) as stream,
            asyncio.TaskGroup() as tasks,
        ):
            incoming = tasks.create_task(anext(stream))
            while (
                subscription.cursor is None
                or book.position(book.get("local-wheels")) is None
            ):
                assert not incoming.done()
                await asyncio.sleep(0.01)

            wheel = dist / "example-1.0-py3-none-any.whl"
            wheel.write_bytes(b"new build")
            event = await incoming
            assert event.data == {
                "feed": "local-wheels",
                "type": "wheel.built",
                "payload": {"file": wheel.name},
            }


async def test_reviews_guide_forwards_only_the_branch_of_passing_builds(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    command = next(
        body for _, body in blocks(DOCS / "feeds.mdx", "bash") if "--input-json" in body
    )
    args = shlex.split(command)
    report = json.loads(args[args.index("--input-json") + 1])
    upstream = create_server(tmp_path / "upstream.db")
    book = SQLiteStore(tmp_path / "reviews.db")
    async with serve(upstream.http_app()) as (base, _), asyncio.timeout(10):
        url = f"{base}/mcp"
        relay = example(
            tmp_path, "feeds.mdx", "reviews.py", **{"http://127.0.0.1:8765/mcp": url}
        )["server"]
        async with (
            Client(url) as publisher,
            Client(relay, extensions=[EventsClientExtension()]) as reviewer,
        ):
            await publisher.call_tool("create_feed", {"name": report["feed"]})
            subscription = subscribe_events(
                reviewer, FEED_EVENT, {"feeds": ["passed-builds"]}, delivery="push"
            )
            async with (
                aclosing(aiter(subscription)) as stream,
                asyncio.TaskGroup() as tasks,
            ):
                incoming = tasks.create_task(anext(stream))
                while subscription.cursor is None:
                    assert not incoming.done()
                    await asyncio.sleep(0.01)
                failed = {
                    **report,
                    "context": {**report["context"], "status": "failed"},
                }
                # A skipped event still checkpoints the relay, proving its upstream
                # stream is active before the documented successful build is sent.
                while book.position(book.get("passed-builds")) is None:
                    await publisher.call_tool("publish", failed)
                    await asyncio.sleep(0.05)
                assert not incoming.done()

                await publisher.call_tool("publish", report)
                assert (await incoming).data == {
                    "feed": "passed-builds",
                    "type": "review.ready",
                    "payload": {"branch": report["context"]["branch"]},
                }


async def test_configurable_wheels_type_from_guide(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    scope = example(tmp_path, "feeds.mdx", "wheels.py")
    [source] = [
        body
        for _, body in blocks(DOCS / "feeds.mdx", "python")
        if 'FeedType("wheels"' in body
    ]
    script = tmp_path / "configurable_wheels.py"
    script.write_text(source, encoding="utf-8")
    server = runpy.run_path(str(script), init_globals=scope)["server"]
    async with Client(server) as client:
        listing = await client.call_tool("list_feed_types", {})
        assert "wheels" in {
            item["type"] for item in listing.structured_content["result"]
        }
        result = await client.call_tool(
            "create_feed",
            {"name": "builds", "type": "wheels", "config": {"seconds": 30}},
        )
        details = result.structured_content
        assert details["config"] == {"seconds": 30}
        assert (
            details["events"]["wheel.built"]["properties"]["file"]["type"] == "string"
        )
