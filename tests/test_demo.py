"""Exercise the actual viewer and subprocesses using only loopback sockets."""

import asyncio
import json
import os
import re
import signal
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

import httpx
import pytest
from fastmcp import Client
from support import serve

from croncierge import FEED_EVENT, SQLiteStore, create_server

DEMO = Path(__file__).parents[1] / "demo.py"


async def viewer_url(demo):
    assert demo.stdout is not None
    async with asyncio.timeout(70):
        while line := await demo.stdout.readline():
            if match := re.search(r"Open (http://127\.0\.0\.1:\d+)", line.decode()):
                return match[1]
    pytest.fail("The demo exited before publishing the viewer URL.")


@pytest.fixture
async def viewer(tmp_path):
    demo = await asyncio.create_subprocess_exec(
        sys.executable,
        str(DEMO),
        "--no-open",
        cwd=tmp_path,
        stdout=asyncio.subprocess.PIPE,
    )
    try:
        url = await viewer_url(demo)
        async with httpx.AsyncClient(
            base_url=url, headers={"Origin": url}, trust_env=False, timeout=35
        ) as http:
            yield http
    finally:
        if demo.returncode is None:
            demo.terminate()
            await asyncio.wait_for(demo.wait(), timeout=20)


async def wait_for(http, stage):
    async with asyncio.timeout(45), http.stream("GET", "/trace") as stream:
        stream.raise_for_status()
        async for line in stream.aiter_lines():
            if not line.startswith("data: "):
                continue
            trace = {item["stage"]: item for item in json.loads(line[6:])}
            assert "failed" not in trace, trace.get("failed")
            if stage in trace:
                return trace
    pytest.fail(f"Stream closed before {stage}")


async def test_demo_connects_independent_processes_and_verifies_saved_event(
    viewer, tmp_path
):
    page = await viewer.get("/")
    assert page.status_code == 200
    assert (
        (await viewer.get("/favicon.svg"))
        .headers["content-type"]
        .startswith("image/svg+xml")
    )
    note = "Check the CI results for release 21."
    params = {"note": note, "seconds": 8}
    assert (
        await viewer.post(
            "/call", headers={"Origin": "https://other.example"}, json=params
        )
    ).status_code == 403
    assert (
        await viewer.post("/call", json={**params, "seconds": -1})
    ).status_code == 400
    assert (await viewer.post("/call", json=params)).status_code == 202
    trace = await wait_for(viewer, "saved")
    assert (
        len(
            {
                trace["ready"]["scheduler"]["pid"],
                trace["ready"]["inbox"]["pid"],
                trace["connected"]["pid"],
                trace["caller"]["pid"],
            }
        )
        == 4
    )
    assert trace["listening"]["cursor"] is not None
    assert trace["exit"]["pid"] == trace["caller"]["pid"]
    assert trace["exit"]["code"] == 0
    schedule = trace["exit"]["receipt"]
    event = trace["received"]["event"]
    assert datetime.fromisoformat(trace["exit"]["at"]) < datetime.fromisoformat(
        schedule["next_at"]
    )
    assert re.fullmatch(r"review/[a-f0-9]+/wake", schedule["name"])
    assert schedule["type"] == "clock"
    assert trace["listening"]["arguments"] == {
        "feeds": [schedule["name"], schedule["name"].removesuffix("wake") + "ping"],
        "types": ["clock.fired"],
    }
    request = trace["caller"]["request"]
    assert trace["caller"]["tool"] == "create_clock"
    assert request["name"] == schedule["name"]
    assert event["name"] == FEED_EVENT
    assert event["data"] == {
        "feed": schedule["name"],
        "type": "clock.fired",
        "payload": {
            "note": note,
            "context": request["context"],
            "scheduled_for": schedule["next_at"],
        },
    }
    assert request["context"] == schedule["config"]["context"]
    assert event["eventId"] == trace["saved"]["event_id"]
    [path] = (tmp_path / ".croncierge" / "demo").glob("*.json")
    assert Path(trace["saved"]["path"]) == path
    assert json.loads(path.read_text()) == event


async def test_viewer_cancels_a_pending_call_on_the_actual_scheduler(viewer, tmp_path):
    params = {"note": "Cancel this review", "seconds": 30}
    assert (await viewer.post("/call", json=params)).status_code == 202
    trace = await wait_for(viewer, "exit")
    assert (await viewer.post("/call", json=params)).status_code == 409
    run_id = trace["exit"]["receipt"]["config"]["context"]["run_id"]
    current = {"schedule_id": run_id}
    assert (await viewer.request("DELETE", "/call", json=current)).status_code == 202
    cancelled = await wait_for(viewer, "cancelled")
    assert cancelled["cancelled"]["schedule_id"] == run_id
    assert "received" not in cancelled and "saved" not in cancelled
    assert not list(tmp_path.rglob("*.json"))


async def test_viewer_is_scoped_to_its_own_schedules_and_plan(viewer):
    assert (
        await viewer.post("/schedules", headers={"Origin": "https://other.example"})
    ).status_code == 403
    for invalid in (
        {"kind": "ping", "seconds": 1},
        {"kind": "other"},
        {"kind": "wake", "url": "https://other.example"},
        {"note": "a" * 241},
        {"seconds": True},
        ["wake"],
    ):
        assert (await viewer.post("/call", json=invalid)).status_code == 400
    assert (await viewer.post("/call", content=b"{}")).status_code == 415
    assert (await viewer.post("/call", json={"kind": "ping"})).status_code == 202
    trace = await wait_for(viewer, "exit")
    schedule = trace["exit"]["receipt"]
    assert trace["state"]["interval"] == 5
    assert schedule["config"]["when"] == "every 5s"
    assert datetime.fromisoformat(schedule["config"]["until"]) <= (
        datetime.fromisoformat(trace["exit"]["at"]) + timedelta(minutes=5)
    )
    current = {"kind": "ping", "schedule_id": schedule["config"]["context"]["run_id"]}
    assert (
        await viewer.patch("/call", json={**current, "action": "snooze"})
    ).status_code == 400
    assert (
        await viewer.patch("/call", json={**current, "action": "pause"})
    ).status_code == 202
    listing = (await viewer.post("/schedules")).json()
    [paused] = listing["schedules"]
    assert paused["status"] == "paused"
    assert paused["name"] == schedule["name"]
    assert paused["config"] == schedule["config"]
    assert listing["request"] == {"names": trace["listening"]["arguments"]["feeds"]}
    assert (await viewer.request("DELETE", "/call", json=current)).status_code == 202

    # An old tab must not be able to cancel a replacement ping.
    assert (await viewer.post("/call", json={"kind": "ping"})).status_code == 202
    assert (await viewer.request("DELETE", "/call", json=current)).status_code == 409
    assert (
        await viewer.request("DELETE", "/call", json={"kind": "ping"})
    ).status_code == 400
    [replacement] = (await viewer.post("/schedules")).json()["schedules"]
    assert replacement["name"] == schedule["name"]
    assert (
        replacement["config"]["context"]["run_id"]
        != schedule["config"]["context"]["run_id"]
    )
    assert replacement["status"] == "active"


@pytest.fixture
def chrome():
    return pytest.importorskip(
        "playwright.async_api",
        reason="Run with uv run --group browser pytest to include Chrome.",
    )


async def test_demo_bells_respect_motion_preferences(chrome, viewer):
    async with chrome.async_playwright() as driver:
        browser = await driver.chromium.launch(channel="chrome")
        page = await browser.new_page(
            color_scheme="dark",
            reduced_motion="reduce",
            viewport={"width": 360, "height": 780},
        )
        await page.clock.install()
        await page.goto(str(viewer.base_url))
        await chrome.expect(page.locator("#connection.live")).to_be_visible()
        scene = page.locator("canvas.bells")
        await chrome.expect(scene).to_have_attribute("aria-hidden", "true")

        async def frame():
            await page.clock.fast_forward(1500)
            return await scene.evaluate("canvas => canvas.toDataURL()")

        async def change_motion(preference):
            # Chromium dispatches the media query change after emulate_media returns.
            await page.evaluate("""() => {
                window.motionChanged = new Promise(resolve =>
                    matchMedia("(prefers-reduced-motion: reduce)")
                        .addEventListener("change", () => resolve(true), {once: true})
                );
            }""")
            await page.emulate_media(reduced_motion=preference)
            async with asyncio.timeout(5):
                await page.evaluate("window.motionChanged")

        await chrome.expect(scene).to_be_visible()
        still = await frame()
        assert await frame() == still
        await change_motion("no-preference")
        moving = await frame()
        assert await frame() != moving
        await change_motion("reduce")
        assert await frame() == still
        await chrome.expect(
            page.get_by_role("button", name="Wake me in 8s")
        ).to_be_enabled()
        await browser.close()


async def test_chrome_shows_a_real_receipt_and_cancels_at_phone_width(
    chrome, viewer, tmp_path
):
    """Exercise the visible controls and the raw records behind each row."""
    async with chrome.async_playwright() as driver:
        browser = await driver.chromium.launch(channel="chrome")
        page = await browser.new_page(viewport={"width": 1200, "height": 825})
        errors = []
        page.on("pageerror", errors.append)
        await page.goto(str(viewer.base_url))
        expect = chrome.expect
        await expect(page.locator("#connection.live")).to_have_text(
            re.compile(r"127\.0\.0\.1:\d+")
        )
        await expect(page.get_by_text("Subscribed to feed.event")).to_be_visible()
        assert await page.locator("aside img").evaluate("img => img.naturalWidth > 0")

        async def inspect(stage):
            row = page.locator(f"details[data-stage='{stage}']").last
            await row.locator("summary").click()
            raw = row.locator("pre")
            await expect(raw).to_be_visible()
            return json.loads(await raw.inner_text())

        note = "Check <FastMCP> on PyPI & show the latest version."
        await page.get_by_label("Note for the worker").fill(note)
        await page.get_by_label("Call back in").select_option("10")
        await page.get_by_role("button", name="Wake me in 10s").click()
        await expect(page.locator("#wakeStatus")).to_be_visible(timeout=30000)
        assert await page.locator("#wakeTime").inner_text()
        exited = await inspect("exit")
        assert exited["code"] == 0
        schedule = exited["receipt"]
        assert schedule["config"]["note"] == note

        # Reloading the observer should reattach to the same worker.
        await page.reload()
        await expect(page.locator("#wakeStatus")).to_be_visible()
        await page.evaluate(
            "document.addEventListener('ring', () => { window.rings = (window.rings ?? 0) + 1 })"
        )
        await expect(page.locator("#proof")).to_be_visible(timeout=35000)
        assert await page.evaluate("window.rings") == 1
        await expect(page.locator("#memo")).to_have_text(note)
        received = await inspect("received")
        assert received["event"]["data"]["feed"] == schedule["name"]
        assert (
            received["event"]["data"]["payload"]["context"]
            == schedule["config"]["context"]
        )
        assert datetime.fromisoformat(exited["at"]) < datetime.fromisoformat(
            received["at"]
        )
        [receipt] = (tmp_path / ".croncierge" / "demo").glob("*.json")
        assert await page.locator("#copy").get_attribute("title") == str(receipt)
        assert json.loads(receipt.read_text()) == received["event"]

        await page.get_by_role("button", name="Details").click()
        await expect(
            page.get_by_text("record_callback", exact=True)
        ).to_be_in_viewport()
        await expect(page.locator("details[data-stage=received] pre")).to_be_visible()
        await page.get_by_role("button", name="Summary").click()
        await page.set_viewport_size({"width": 375, "height": 740})
        assert await page.evaluate("document.documentElement.scrollWidth <= innerWidth")
        await page.get_by_label("Call back in").select_option("30")
        await page.get_by_role("button", name="Wake me in 30s").click()
        await expect(page.locator("#wakeStatus")).to_be_visible(timeout=30000)
        before = (await inspect("exit"))["receipt"]
        await page.get_by_role("button", name="Snooze for 10 more seconds").click()
        after = (await inspect("updated"))["receipt"]
        assert after["name"] == before["name"]
        assert after["config"]["context"] == before["config"]["context"]
        assert datetime.fromisoformat(after["next_at"]) == datetime.fromisoformat(
            before["next_at"]
        ) + timedelta(seconds=10)
        await page.get_by_role("button", name="Cancel").click()
        await expect(page.get_by_text("Wake-up cancelled")).to_be_visible()
        assert list(receipt.parent.glob("*.json")) == [receipt]
        assert not errors
        await browser.close()


async def test_chrome_overlapping_wake_and_pings_share_a_live_worker(
    chrome, viewer, tmp_path
):
    async with chrome.async_playwright() as driver:
        browser = await driver.chromium.launch(channel="chrome")
        context = await browser.new_context(viewport={"width": 1150, "height": 810})
        page = await context.new_page()
        other = await context.new_page()
        errors = []
        for tab in (page, other):
            tab.on("pageerror", errors.append)
            await tab.goto(str(viewer.base_url))
        expect = chrome.expect
        await other.get_by_label("Note for the worker").fill("Check deployment.")
        await other.get_by_role("button", name="Ping every 5s").click()
        await expect(page.locator("#pingStatus")).to_be_visible(timeout=30000)
        await other.close()
        await page.get_by_label("Note for the worker").fill("Review metrics.")
        await page.get_by_label("Call back in").select_option("10")
        await page.get_by_role("button", name="Wake me in 10s").click()
        await expect(page.get_by_text("Ping 1 received")).to_be_visible(timeout=30000)
        await expect(page.get_by_text("Saved to inbox")).to_be_in_viewport()
        await page.get_by_role("button", name="Pause").click()
        await page.get_by_role("button", name="View schedules").click()
        dialog = page.get_by_role("dialog")
        await expect(dialog).to_contain_text("Paused")
        await expect(dialog).to_contain_text("Wake-up call")
        await page.get_by_role("button", name="Refresh").click()
        await page.keyboard.press("Escape")
        await expect(dialog).to_be_hidden()
        await expect(page.locator("#memo")).to_have_text(
            "Review metrics.", timeout=30000
        )
        # The second ping deadline passed with the schedule paused.
        await expect(page.get_by_text("Ping 2 received")).to_have_count(0)
        await page.get_by_role("button", name="Resume").click()
        await expect(page.get_by_text("Ping 2 received")).to_be_visible(timeout=18000)
        await page.get_by_role("button", name="Stop").click()
        await expect(page.locator("#ping")).to_be_visible()
        await page.get_by_role("button", name="View schedules").click()
        await expect(dialog).to_contain_text("No schedules")
        records = [
            json.loads(p.read_text())
            for p in (tmp_path / ".croncierge" / "demo").glob("*.json")
        ]
        assert len(records) == len({r["eventId"] for r in records}) == 3
        pings = [
            record["data"]
            for record in records
            if record["data"]["payload"]["note"] == "Check deployment."
        ]
        assert len(pings) == 2 and pings[0]["feed"] == pings[1]["feed"]
        assert pings[0]["payload"]["context"] == pings[1]["payload"]["context"]
        assert not errors
        await browser.close()


@pytest.mark.skipif(os.name != "posix", reason="POSIX process groups")
async def test_ctrl_c_cleans_up_only_the_viewer_schedules(tmp_path, monkeypatch):
    monkeypatch.delenv("CRONCIERGE_TOKEN", raising=False)
    delete = SQLiteStore.delete

    def slow_delete(store, name, *, expected_id=None):
        # A real server may need longer than subprocess.run's SIGINT grace.
        time.sleep(0.35)
        return delete(store, name, expected_id=expected_id)

    monkeypatch.setattr(SQLiteStore, "delete", slow_delete)
    async with (
        serve(create_server(tmp_path / "external.db").http_app()) as (base, _),
        Client(base + "/mcp") as owner,
    ):
        original = await owner.call_tool(
            "create_clock",
            {"name": "other-project", "when": "in 30m"},
        )
        demo = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "croncierge.cli",
            "dev",
            "demo",
            "--url",
            base + "/mcp",
            "--no-open",
            "--output",
            str(tmp_path / "receipts"),
            start_new_session=True,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )
        try:
            url = await viewer_url(demo)
            async with httpx.AsyncClient(
                base_url=url, headers={"Origin": url}, trust_env=False, timeout=20
            ) as http:
                for params in [{"kind": "ping"}, {"kind": "wake", "seconds": 90}]:
                    (await http.post("/call", json=params)).raise_for_status()
                snapshot = (await http.post("/schedules")).json()["schedules"]
                assert len(snapshot) == 2
                ping = next(feed for feed in snapshot if feed["name"].endswith("/ping"))
                (
                    await http.patch(
                        "/call",
                        json={
                            "kind": "ping",
                            "schedule_id": ping["config"]["context"]["run_id"],
                            "action": "pause",
                        },
                    )
                ).raise_for_status()
                async with http.stream("GET", "/trace") as stream:
                    lines = stream.aiter_lines()
                    assert (await anext(lines)).startswith("data: ")
                    os.killpg(demo.pid, signal.SIGINT)
                    output, _ = await asyncio.wait_for(demo.communicate(), 15)
                assert demo.returncode == 0 and b"Traceback" not in output, (
                    output.decode()
                )
            after = await owner.call_tool("list_feeds", {})
            [remaining] = after.structured_content["result"]
            assert remaining["name"] == original.structured_content["name"]
            assert remaining["next_at"] == original.structured_content["next_at"]
        finally:
            if demo.returncode is None:
                demo.terminate()
                await demo.wait()


async def test_viewer_feed_controls_reject_unknown_calls_and_cross_origin(viewer):
    data = {
        "name": "watch",
        "type": "pypi",
        "config": {"package": "dagster"},
        "inbox": False,
    }
    assert (
        await viewer.post(
            "/feeds", json=data, headers={"Origin": "https://other.example"}
        )
    ).status_code == 403
    assert (await viewer.post("/feeds", content=b"{}")).status_code == 415
    for bad in [
        {"type": "clock", "config": {"when": "every 1m"}},
        {"type": "incidents", "config": {"service": "https://example.org"}},
        {"type": "earthquake", "config": {"min_magnitude": "3.0"}},
        {"type": "catalog", "config": {"source": "status/github"}},
        {"type": "uptime", "config": {"url": "https://example.org"}},
        {"config": {"package": "https://example.org"}},
        {"config": {"package": "fastmcp", "every": "1s"}},
        {"tool": "delete_feed"},
    ]:
        assert (await viewer.post("/feeds", json=data | bad)).status_code == 400
    assert (
        await viewer.request("DELETE", "/feeds", json={"id": "watch"})
    ).status_code == 409


@pytest.mark.parametrize("external", [False, True])
async def test_feed_watch_is_scoped_and_uses_real_mcp_push(
    tmp_path, monkeypatch, external
):
    from fastmcp_events import EventsClientExtension

    from croncierge import Batch, FeedUpdate, get_feed

    monkeypatch.syspath_prepend(str(DEMO.parent))
    from examples.viewer_feeds import Watches
    from examples.worker import Conflict, Worker

    release = asyncio.Event()

    async def poll(self, cursor):
        await release.wait()
        return Batch(
            "release-1",
            {
                "1": FeedUpdate(
                    feed="github/prefecthq/fastmcp",
                    kind="release",
                    title="<script>untrusted</script>",
                    occurred_at=datetime.now().astimezone(),
                    url="https://github.com/prefecthq/fastmcp/releases",
                )
            },
        )

    monkeypatch.setattr(type(get_feed("github/prefecthq/fastmcp")), "poll", poll)
    server = create_server(tmp_path / "server.db", scheduler="local")
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        observed = asyncio.Event()
        log = []

        def report(stage, **values):
            log.append((stage, values))
            if stage == "observed":
                observed.set()

        worker = Worker(client, client, "unused", tmp_path, report)
        watches = Watches(worker, external=external)
        await watches.discover()
        await client.call_tool("create_topic", {"name": "unrelated"})
        receipt = await watches.add(
            {
                "name": "fastmcp-github",
                "type": "github",
                "config": {"repository": "PrefectHQ/fastmcp"},
                "inbox": True,
            }
        )
        try:
            assert receipt["config"] == {
                "repository": "prefecthq/fastmcp",
                "every": "20m",
            }
            [item] = watches.snapshot()
            with pytest.raises(Conflict):
                await watches.stop({"name": "unrelated"})
            await client.call_tool(
                "publish", {"feed": "unrelated", "message": "private"}
            )
            assert item["listening"]
            assert log[0][0] == "created" and log[0][1]["cursor"] is not None
            assert log[0][1]["tool"] == "create_github_feed"
            assert log[0][1]["request"] == {
                "name": "fastmcp-github",
                "inbox": True,
                "repository": "prefecthq/fastmcp",
                "every": "20m",
            }
            release.set()
            await asyncio.wait_for(observed.wait(), timeout=5)
            assert [v["event"]["data"]["feed"] for k, v in log if k == "observed"] == [
                "fastmcp-github"
            ]
            await watches.stop({"id": item["id"]})
            with pytest.raises(Conflict):
                await watches.stop({"id": item["id"]})
            remaining = {f.name for f in await server.list_feeds()}
            assert remaining == (
                {"fastmcp-github", "unrelated"} if external else {"unrelated"}
            )
        finally:
            await watches.close()


@pytest.mark.parametrize("change", ["pause", "delete"])
async def test_private_viewer_stops_listening_without_deleting_a_stale_feed(
    tmp_path, monkeypatch, change
):
    from fastmcp_events import EventsClientExtension

    from croncierge._http import PublicFeed

    monkeypatch.syspath_prepend(str(DEMO.parent))
    from examples.viewer_feeds import Watches
    from examples.worker import Conflict, Worker

    async def no_upstream(self, cursor):
        return None

    monkeypatch.setattr(PublicFeed, "read", no_upstream)
    server = create_server(tmp_path / "stale-watch.db", scheduler="local")
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        worker = Worker(
            client, client, "unused", tmp_path, lambda *args, **kwargs: None
        )
        watches = Watches(worker, external=False)
        await watches.discover()
        try:
            await watches.add(
                {
                    "name": "fastmcp-github",
                    "type": "github",
                    "config": {"repository": "PrefectHQ/fastmcp"},
                    "inbox": False,
                }
            )
            [item] = watches.snapshot()
            assert item["listening"]
            listener = watches.listeners[item["id"]]
            if change == "pause":
                await client.call_tool(
                    "update_feed", {"name": "fastmcp-github", "paused": True}
                )
            else:
                await client.call_tool("delete_feed", {"name": "fastmcp-github"})
            before = (await client.call_tool("list_feeds", {})).structured_content
            assert [feed["status"] for feed in before["result"]] == (
                ["paused"] if change == "pause" else []
            )
            with pytest.raises(Conflict, match="Stopped listening"):
                await watches.stop({"id": item["id"]})
            assert watches.snapshot() == []
            assert listener.cancelled()
            after = (await client.call_tool("list_feeds", {})).structured_content
            assert after == before
        finally:
            await watches.close()


async def test_feed_dialog_uses_available_schemas(chrome, viewer):
    async with chrome.async_playwright() as driver:
        browser = await driver.chromium.launch(channel="chrome")
        page = await browser.new_page(viewport={"width": 375, "height": 750})
        await page.goto(str(viewer.base_url))
        await page.get_by_role("button", name="Add feed").click()
        dialog = page.get_by_role("dialog", name="Add feed")
        await chrome.expect(dialog.get_by_label("Check every")).to_have_value("5m")
        await chrome.expect(dialog.get_by_label("Package")).to_have_attribute(
            "placeholder", "fastmcp"
        )
        await dialog.get_by_label("Feed type").select_option("github")
        await chrome.expect(dialog.get_by_label("Repository")).to_have_attribute(
            "placeholder", "PrefectHQ/fastmcp"
        )
        await chrome.expect(dialog.get_by_label("Check every")).to_have_value("20m")
        await dialog.get_by_label("Feed name").fill("watch")
        await dialog.get_by_label("Repository").fill("<script>invalid</script>")
        await dialog.get_by_role("button", name="Create feed").click()
        await chrome.expect(dialog.get_by_role("alert")).to_contain_text("repository")
        assert await dialog.locator("script").count() == 0
        assert await dialog.evaluate("el => el.scrollWidth <= el.clientWidth")

        # Inspect the browser's request without starting any upstream polling.
        submissions = []

        async def intercept(route):
            submissions.append(route.request.post_data_json)
            await route.fulfill(status=409, body="Preview only")

        await page.route("**/feeds", intercept)
        await dialog.get_by_label("Feed type").select_option("incidents")
        assert not await dialog.locator('option[value="catalog"]').count()
        await chrome.expect(
            dialog.get_by_role("combobox", name="Service", exact=True)
        ).to_have_value("github")
        await dialog.get_by_role("combobox", name="Service", exact=True).select_option(
            "vercel"
        )
        await chrome.expect(dialog.get_by_label("Check every")).to_have_value("2m")
        await dialog.get_by_role("button", name="Create feed").click()
        await chrome.expect(dialog.get_by_role("alert")).to_have_text("Preview only")
        assert submissions[-1]["config"] == {"service": "vercel", "every": "2m"}
        await dialog.get_by_label("Feed type").select_option("earthquake")
        magnitude = dialog.get_by_label("Minimum magnitude")
        await chrome.expect(magnitude).to_have_value("4.5")
        for attr, value in [("min", "0"), ("max", "10"), ("step", "0.1")]:
            await chrome.expect(magnitude).to_have_attribute(attr, value)
        await magnitude.fill("2.5")
        await dialog.get_by_role("button", name="Create feed").click()
        await chrome.expect(dialog.get_by_role("alert")).to_have_text("Preview only")
        assert submissions[-1]["config"] == {"min_magnitude": 2.5, "every": "2m"}
        await chrome.expect(page.locator("#feedScope")).to_contain_text(
            "Only changes after the first check"
        )
        await dialog.get_by_label("Feed type").select_option("rain")
        await chrome.expect(page.locator("#feedScope")).to_contain_text(
            "on the first check"
        )
        await chrome.expect(dialog.get_by_label("Latitude")).to_be_empty()
        await chrome.expect(dialog.get_by_label("Day", exact=True)).to_have_value(
            "tomorrow"
        )
        await chrome.expect(dialog.get_by_label("Rain chance (%)")).to_have_value("50")
        await chrome.expect(dialog.get_by_label("Check every")).to_have_value("1h")
        await dialog.get_by_label("Latitude").fill("47.6062")
        await dialog.get_by_label("Longitude").fill("-122.3321")
        await dialog.get_by_label("Day", exact=True).select_option("today")
        await dialog.get_by_role("button", name="Create feed").click()
        await chrome.expect(dialog.get_by_role("alert")).to_have_text("Preview only")
        assert submissions[-1]["config"] == {
            "latitude": 47.6062,
            "longitude": -122.3321,
            "threshold": 50,
            "day": "today",
            "every": "1h",
        }
        assert await dialog.evaluate("el => el.scrollWidth <= el.clientWidth")
        await browser.close()


@pytest.mark.parametrize("outcome", ["ok", "retrying"])
async def test_viewer_status_uses_server_checks_without_emitting_events(
    tmp_path, monkeypatch, outcome
):
    from fastmcp_events import EventsClientExtension

    from croncierge import Batch, get_feed

    monkeypatch.syspath_prepend(str(DEMO.parent))
    from examples.viewer_feeds import Watches
    from examples.worker import Conflict, Worker

    release = asyncio.Event()

    async def poll(self, cursor):
        await release.wait()
        if outcome == "retrying":
            raise ValueError("private upstream failure")
        return Batch("baseline")

    monkeypatch.setattr(type(get_feed("pypi/fastmcp")), "poll", poll)
    server = create_server(tmp_path / "checks.db", scheduler="local")
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        stages = []
        changed = asyncio.Event()
        worker = Worker(
            client,
            client,
            "unused",
            tmp_path,
            lambda stage, **kwargs: stages.append(stage),
        )
        watches = Watches(worker, external=True, notify=changed.set)
        await watches.discover()
        try:
            await watches.add(
                {
                    "name": "fastmcp-pypi",
                    "type": "pypi",
                    "config": {"package": "fastmcp"},
                    "inbox": False,
                }
            )
            await asyncio.wait_for(changed.wait(), timeout=3)
            [item] = watches.snapshot()
            assert item["listening"] and item["check"]["status"] == "pending"
            key = item["id"]
            with pytest.raises(Conflict):
                await watches.refresh({"id": "unrelated"})
            release.set()
            await asyncio.wait_for(watches.probes[key], timeout=5)
            [updated] = watches.snapshot()
            assert updated["check"]["status"] == outcome
            assert bool(updated["check"]["last_success_at"]) == (outcome == "ok")
            assert stages == ["created"]
            await server.update_feed("fastmcp-pypi", paused=True)
            await watches.refresh({"id": key})
            [changed_item] = watches.snapshot()
            assert changed_item["check"]["status"] == "changed"
            assert not changed_item["listening"] and watches.listeners[key].done()
        finally:
            await watches.close()
        assert not watches.probes and not watches.listeners and not watches.checks


async def test_viewer_holds_first_rain_match_until_create_returns(
    tmp_path, monkeypatch
):
    from fastmcp_events import EventsClientExtension

    from croncierge import Batch
    from croncierge.weather import RainForecast, _Rain

    monkeypatch.syspath_prepend(str(DEMO.parent))
    from contextlib import aclosing

    from examples import viewer_feeds
    from examples.viewer_feeds import Watches
    from examples.worker import Worker

    received = asyncio.Event()
    observed = asyncio.Event()
    events = []
    server = create_server(tmp_path / "rain.db", scheduler="local")
    subscribe = viewer_feeds.subscribe_events

    # Keep the real MCP stream, and signal when it actually yields the event.
    class ObservedStream:
        def __init__(self, client, name, arguments, **options):
            assert name == FEED_EVENT
            assert arguments == {"feeds": ["rain-watch"], "types": ["rain.forecast"]}
            assert options == {"delivery": "push"}
            self.stream = subscribe(client, name, arguments, **options)

        @property
        def cursor(self):
            return self.stream.cursor

        async def __aiter__(self):
            async with aclosing(aiter(self.stream)) as stream:
                async for item in stream:
                    received.set()
                    yield item

    async def immediate(self, cursor):
        now = datetime.now().astimezone()
        forecast = RainForecast(
            date=now.date(), timezone="UTC", hour=now, probability=80, summary="Rain"
        )
        return Batch("first", {"first": forecast})

    def report(stage, **data):
        if stage == "observed":
            events.append(data["event"])
            observed.set()

    monkeypatch.setattr(_Rain, "poll", immediate)
    monkeypatch.setattr(viewer_feeds, "subscribe_events", ObservedStream)
    async with (
        asyncio.timeout(8),
        Client(server, extensions=[EventsClientExtension()]) as client,
    ):
        worker = Worker(client, client, "unused", tmp_path, report)
        watches = Watches(worker, external=True)
        await watches.discover()
        original_call = worker._call

        async def delay_receipt(tool, args):
            receipt = await original_call(tool, args)
            if tool == "create_weather_feed" and not args.get("preview"):
                await received.wait()
                assert not events and not watches.listeners and not watches.snapshot()
            return receipt

        monkeypatch.setattr(worker, "_call", delay_receipt)
        config = {"latitude": 47.6062, "longitude": -122.3321}
        try:
            await watches.add(
                {"name": "rain-watch", "type": "rain", "config": config, "inbox": False}
            )
            await observed.wait()
            [record] = (await server.list_events("rain-watch")).events
            assert [e["eventId"] for e in events] == [record.event_id]
            assert events[0]["data"]["type"] == "rain.forecast"
            [task] = watches.listeners.values()
        finally:
            await watches.close()
        assert task.done() and not watches.listeners and not watches.probes
        assert len(events) == 1


@pytest.mark.parametrize("failure", ["conflict", "bad-receipt", "cancelled"])
async def test_viewer_does_not_attach_on_failed_creation(
    tmp_path, monkeypatch, failure
):
    from fastmcp.exceptions import ToolError
    from fastmcp_events import EventsClientExtension

    from croncierge._http import PublicFeed

    monkeypatch.syspath_prepend(str(DEMO.parent))
    from examples.viewer_feeds import Watches
    from examples.worker import Conflict, Worker

    async def silent(self, cursor):
        return None

    monkeypatch.setattr(PublicFeed, "read", silent)
    server = create_server(tmp_path / "collision.db", scheduler="local")
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        worker = Worker(
            client, client, "unused", tmp_path, lambda *args, **kwargs: None
        )
        watches = Watches(worker, external=False)
        await watches.discover()
        listeners = []
        listen = watches._listen

        async def track(key, subscription, accepted):
            listeners.append(asyncio.current_task())
            await listen(key, subscription, accepted)

        monkeypatch.setattr(watches, "_listen", track)
        original_call = worker._call

        async def competing_create(tool, args):
            if tool == "create_pypi_feed" and not args.get("preview"):
                if failure == "cancelled":
                    raise asyncio.CancelledError
                if failure == "conflict":
                    await server.create_feed("collision")
                receipt = await original_call(tool, args)
                return {**receipt, "events": {"different": {}}}
            return await original_call(tool, args)

        monkeypatch.setattr(worker, "_call", competing_create)
        errors = {
            "conflict": ToolError,
            "cancelled": asyncio.CancelledError,
            "bad-receipt": Conflict,
        }
        with pytest.raises(errors[failure]):
            await watches.add(
                {
                    "name": "collision",
                    "type": "pypi",
                    "config": {"package": "fastmcp"},
                    "inbox": False,
                }
            )
        assert not watches.snapshot() and not watches.listeners and not watches.probes
        await watches.close()
        [pending] = listeners
        assert pending and pending.done()
        if failure == "cancelled":
            assert not await server.list_feeds()
            return
        assert (await server.get_feed("collision")).type == (
            "topic" if failure == "conflict" else "pypi"
        )


@pytest.mark.parametrize("stall", [False, True])
async def test_viewer_push_failure_prevents_creation(tmp_path, monkeypatch, stall):
    from fastmcp_events import EventsClientExtension

    monkeypatch.syspath_prepend(str(DEMO.parent))
    from examples import viewer_feeds
    from examples.worker import Conflict, Worker

    closed = asyncio.Event()

    class RefusedStream:
        cursor = None

        def __aiter__(self):
            return self

        async def __anext__(self):
            if stall:
                await asyncio.Event().wait()
            raise RuntimeError("push refused")

        async def aclose(self):
            closed.set()

    monkeypatch.setattr(
        viewer_feeds, "subscribe_events", lambda *a, **kw: RefusedStream()
    )
    monkeypatch.setattr(viewer_feeds, "_PUSH_TIMEOUT", 0.05)
    server = create_server(tmp_path / "refused.db")
    reports = []
    async with Client(server, extensions=[EventsClientExtension()]) as client:
        worker = Worker(
            client,
            client,
            "unused",
            tmp_path,
            lambda stage, **kw: reports.append(stage),
        )
        watches = viewer_feeds.Watches(worker, external=False)
        await watches.discover()
        with pytest.raises(Conflict, match="push subscription"):
            await watches.add(
                {
                    "name": "watch",
                    "type": "pypi",
                    "config": {"package": "fastmcp"},
                    "inbox": False,
                }
            )
        assert closed.is_set() and not reports
        assert not watches.snapshot() and not watches.listeners and not watches.probes
        assert not await server.list_feeds()
