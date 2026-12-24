"""Run the standalone listener and examples from the Mintlify guides."""

import asyncio
import json
import re
import runpy
import shlex
import sys
from contextlib import aclosing, suppress
from datetime import UTC, datetime
from pathlib import Path
from textwrap import dedent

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
from support import serve

from croncierge import (
    EVENT,
    FEED_EVENT,
    AllowedWebhooks,
    Fired,
    Schedule,
    available_feeds,
    catalog,
    create_server,
    get_feed,
)
from croncierge.store import SQLiteBook

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"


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

        created = await client.call_tool("create_schedule", tools["create_schedule"])
        schedule = created.structured_content["schedule"]
        preview = await client.call_tool("preview_schedule", tools["preview_schedule"])
        assert len(preview.structured_content["result"]) == 3
        listing = await client.call_tool("list_schedules", tools["list_schedules"])
        assert schedule in listing.structured_content["result"]

        for tool in ("update_schedule", "cancel_schedule"):
            tools[tool]["schedule_id"] = schedule["id"]
        changed = await client.call_tool("update_schedule", tools["update_schedule"])
        assert changed.structured_content["schedule"]["paused"]
        removed = await client.call_tool("cancel_schedule", tools["cancel_schedule"])
        assert removed.structured_content["result"] is True


async def test_message_reference_examples_work_through_mcp(tmp_path):
    name = "message.published"
    request = dict(arguments("reference/tools.mdx"))["publish"]
    documented = EventOccurrence.model_validate(
        dict(arguments("reference/event.mdx"))[name]
    )
    assert documented.name == name
    async with Client(
        create_server(tmp_path / "agenda.db"), extensions=[EventsClientExtension()]
    ) as client:
        filters = {"topic": request["topic"]}
        cursor = (await poll_events_mcp(client, name, filters)).cursor
        result = await client.call_tool("publish", request)
        [event] = (await poll_events_mcp(client, name, filters, cursor=cursor)).events
    receipt = result.structured_content
    assert receipt["event_id"] == event.event_id
    assert receipt["topic"] == request["topic"]
    assert datetime.fromisoformat(receipt["published_at"]) == datetime.fromisoformat(
        event.timestamp
    )
    assert event.name == name
    assert event.data == documented.data


def test_calendar_examples_use_the_dates_and_cadence_in_the_guide():
    now = datetime(2028, 6, 12, 12, tzinfo=UTC)
    schedules = []
    for name, args in arguments("schedules.mdx"):
        if name == "preview_schedule":
            args["name"] = "Preview"
        schedules.append(Schedule.create(now=now, **args))
    assert [s.next_at.hour for s in schedules] == [12, 13, 13, 13]
    assert [s.next_at.minute for s in schedules] == [1, 0, 0, 0]
    assert [t.strftime("%H:%M") for t in schedules[2].preview()] == [
        "09:00",
        "09:10",
        "09:20",
    ]
    assert [t.weekday() for t in schedules[3].preview()] == [0, 1, 2]


def test_documented_event_matches_the_documented_request():
    name = EVENT
    raw = dict(arguments("reference/event.mdx"))[name]
    event = EventOccurrence.model_validate(raw)
    assert name == event.name == EVENT
    request = dict(arguments("reference/tools.mdx"))["create_schedule"]
    schedule = Schedule.create(
        **request, now=datetime(2028, 6, 12, 13, tzinfo=UTC)
    ).model_copy(update={"id": raw["data"]["schedule_id"]})
    actual = Fired.from_schedule(schedule)
    assert event.event_id == actual.event_id
    assert datetime.fromisoformat(event.timestamp) == schedule.next_at
    assert event.data == actual.model_dump(mode="json")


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


async def test_documented_catalog_event_matches_a_parsed_github_release(monkeypatch):
    documented = EventOccurrence.model_validate(
        dict(arguments("reference/event.mdx"))[FEED_EVENT]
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
    [(key, update)] = changes.events.items()
    assert documented.name == FEED_EVENT
    assert documented.event_id == f"{source.name}:{key}"
    assert documented.data == update.model_dump(mode="json")


@pytest.fixture
async def private_endpoint(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CRONCIERGE_TOKEN", "docs-token")
    server = example(tmp_path, "hosting.mdx", "private_server.py")["server"]
    async with serve(server.http_app()) as (url, _):
        yield url + "/mcp"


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
            request = dict(arguments("reference/tools.mdx"))["create_schedule"]
            async with Client(private_endpoint, auth="docs-token") as caller:
                result = await caller.call_tool(
                    "create_schedule", {**request, "when": "in 2s"}
                )
            while not task.done():
                line = capsys.readouterr().out
                if result.structured_content["schedule"]["id"] in line:
                    assert (
                        request["name"] in line
                        and request["context"]["package"] in line
                    )
                    break
                await asyncio.sleep(0.05)
            else:
                await task
                raise AssertionError("Listener stopped before receiving the callback")
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task


async def test_standalone_listener_receives_documented_schedule(private_endpoint):
    request = dict(arguments("reference/tools.mdx"))["create_schedule"]
    listener = await asyncio.create_subprocess_exec(
        sys.executable,
        str(ROOT / "examples" / "listen.py"),
        "--url",
        private_endpoint,
        "--topic",
        request["topic"],
        stdout=asyncio.subprocess.PIPE,
    )
    assert listener.stdout is not None
    try:
        async with asyncio.timeout(15):
            assert await listener.stdout.readline(), "Listener exited before connecting"
            async with Client(private_endpoint, auth="docs-token") as caller:
                receipt = await caller.call_tool(
                    "create_schedule", {**request, "when": "in 2s"}
                )
            schedule = Schedule.model_validate(receipt.structured_content["schedule"])
            raw = await listener.stdout.readuntil(b"\n}\n")
            event = EventOccurrence.model_validate_json(raw)
            expected = Fired.from_schedule(schedule)
            assert event.name == EVENT
            assert event.event_id == expected.event_id
            assert event.data == expected.model_dump(mode="json")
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
                result = await caller.call_tool(
                    "create_schedule",
                    {"name": "Review", "topic": "releases", "when": "in 1s"},
                )
            schedule = Schedule.model_validate(result.structured_content["schedule"])
            while Fired.from_schedule(schedule).event_id not in capsys.readouterr().out:
                await asyncio.sleep(0.05)


async def test_wheels_guide_emits_a_new_build_after_its_baseline(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    dist = tmp_path / "dist"
    dist.mkdir()
    (dist / "existing-1.0-py3-none-any.whl").write_bytes(b"existing")
    server = example(tmp_path, "feeds.mdx", "wheels.py")["server"]
    book = SQLiteBook(tmp_path / "wheels.db")

    async with (
        Client(server, extensions=[EventsClientExtension()]) as client,
        asyncio.timeout(10),
    ):
        subscription = subscribe_events(
            client, "message.published", {"topic": "builds"}, delivery="push"
        )
        async with (
            aclosing(aiter(subscription)) as stream,
            asyncio.TaskGroup() as tasks,
        ):
            incoming = tasks.create_task(anext(stream))
            while (
                subscription.cursor is None
                or book.feed_position("local-wheels") is None
            ):
                assert not incoming.done()
                await asyncio.sleep(0.01)

            wheel = dist / "example-1.0-py3-none-any.whl"
            wheel.write_bytes(b"new build")
            event = await incoming
            assert event.data == {
                "topic": "builds",
                "message": "Wheel updated",
                "context": {"file": wheel.name},
            }
            assert (
                event.event_id
                == f"local-wheels:{wheel.name}:{wheel.stat().st_mtime_ns}"
            )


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
    book = SQLiteBook(tmp_path / "reviews.db")
    async with serve(upstream.http_app()) as (base, _), asyncio.timeout(10):
        url = f"{base}/mcp"
        relay = example(
            tmp_path, "feeds.mdx", "reviews.py", **{"http://127.0.0.1:8765/mcp": url}
        )["server"]
        async with (
            Client(url) as publisher,
            Client(relay, extensions=[EventsClientExtension()]) as reviewer,
        ):
            subscription = subscribe_events(
                reviewer, "message.published", {"topic": "reviews"}, delivery="push"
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
                while book.feed_position("passed-builds") is None:
                    await publisher.call_tool("publish", failed)
                    await asyncio.sleep(0.05)
                assert not incoming.done()

                await publisher.call_tool("publish", report)
                assert (await incoming).data == {
                    "topic": "reviews",
                    "message": "Checks passed",
                    "context": {"branch": report["context"]["branch"]},
                }
