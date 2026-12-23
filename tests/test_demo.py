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

from croncierge import create_server
from croncierge.store import SQLiteBook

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


def verify_receipt(trace, schedule, request, directory):
    event = trace["received"]["event"]
    assert event["data"]["schedule_id"] == schedule["id"]
    assert event["data"]["note"] == request["note"]
    assert event["data"]["context"] == request["context"]
    assert event["eventId"] == trace["saved"]["event_id"]
    [path] = directory.glob("*.json")
    assert Path(trace["saved"]["path"]) == path
    assert json.loads(path.read_text()) == event


async def test_agent_sets_its_own_alarm_sleeps_and_wakes(viewer, tmp_path):
    note = "Check the CI results for release 21."
    params = {"note": note, "seconds": 3}
    assert (await viewer.post("/call", json=params)).status_code == 202
    trace = await wait_for(viewer, "saved")
    assert "caller" not in trace and "exit" not in trace
    scheduled = trace["scheduled"]
    schedule = scheduled["receipt"]["schedule"]
    assert scheduled["request"]["note"] == note
    assert trace["asleep"]["schedule_id"] == schedule["id"]
    order = ["listening", "scheduled", "asleep", "received", "saved"]
    assert sorted(order, key=lambda stage: trace[stage]["id"]) == order
    assert datetime.fromisoformat(trace["asleep"]["at"]) < datetime.fromisoformat(
        schedule["next_at"]
    )
    verify_receipt(
        trace, schedule, scheduled["request"], tmp_path / ".croncierge" / "demo"
    )


async def test_handoff_crosses_independent_processes(viewer, tmp_path):
    params = {"kind": "handoff", "note": "Check release 21.", "seconds": 8}
    assert (await viewer.post("/call", json=params)).status_code == 202
    trace = await wait_for(viewer, "saved")
    assert "scheduled" not in trace and "asleep" not in trace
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
    schedule = trace["exit"]["receipt"]["schedule"]
    assert datetime.fromisoformat(trace["exit"]["at"]) < datetime.fromisoformat(
        schedule["next_at"]
    )
    verify_receipt(
        trace, schedule, trace["caller"]["request"], tmp_path / ".croncierge" / "demo"
    )


@pytest.mark.parametrize(
    "flags, stages",
    [
        ([], ["scheduled", "asleep"]),
        (["--handoff"], ["caller", "exit"]),
    ],
    ids=["one-agent", "handoff"],
)
async def test_once_prints_each_step_and_exits(tmp_path, flags, stages):
    demo = await asyncio.create_subprocess_exec(
        sys.executable,
        str(DEMO),
        "--once",
        "--delay",
        "5",
        *flags,
        cwd=tmp_path,
        stdout=asyncio.subprocess.PIPE,
    )
    output, _ = await asyncio.wait_for(demo.communicate(), 60)
    assert demo.returncode == 0
    trace = [json.loads(line) for line in output.splitlines()]
    assert [row["stage"] for row in trace] == [
        "ready",
        "connected",
        "listening",
        *stages,
        "received",
        "saved",
    ]
    assert trace[-2]["event"]["data"]["note"] == "Check the error rate for build 284."
    assert Path(trace[-1]["path"]).is_file()


async def test_viewer_serves_its_assets(viewer):
    assert (await viewer.get("/")).status_code == 200
    icon = await viewer.get("/favicon.svg")
    assert icon.headers["content-type"].startswith("image/svg+xml")


@pytest.mark.parametrize("kind, stage", [("wake", "scheduled"), ("handoff", "exit")])
async def test_viewer_cancels_a_pending_call_on_the_actual_scheduler(
    viewer, tmp_path, kind, stage
):
    params = {"kind": kind, "note": "Cancel this review", "seconds": 30}
    assert (await viewer.post("/call", json=params)).status_code == 202
    trace = await wait_for(viewer, stage)
    assert (await viewer.post("/call", json=params)).status_code == 409
    current = {"kind": kind, "schedule_id": trace[stage]["receipt"]["schedule"]["id"]}
    assert (await viewer.request("DELETE", "/call", json=current)).status_code == 202
    cancelled = await wait_for(viewer, "cancelled")
    assert (
        cancelled["cancelled"]["schedule_id"]
        == trace[stage]["receipt"]["schedule"]["id"]
    )
    assert "received" not in cancelled and "saved" not in cancelled
    assert not list(tmp_path.rglob("*.json"))


async def test_viewer_is_scoped_to_its_own_schedules_and_plan(viewer):
    assert (
        await viewer.post("/schedules", headers={"Origin": "https://other.example"})
    ).status_code == 403
    assert (
        await viewer.post(
            "/call", headers={"Origin": "https://other.example"}, json={"seconds": 8}
        )
    ).status_code == 403
    for invalid in (
        {"kind": "ping", "seconds": 1},
        {"kind": "other"},
        {"kind": ["wake"]},
        {"seconds": -1},
        {"kind": "wake", "url": "https://other.example"},
        {"note": "a" * 241},
        {"seconds": True},
        ["wake"],
    ):
        assert (await viewer.post("/call", json=invalid)).status_code == 400
    assert (await viewer.post("/call", content=b"{}")).status_code == 415
    assert (await viewer.post("/call", json={"kind": "ping"})).status_code == 202
    trace = await wait_for(viewer, "scheduled")
    schedule = trace["scheduled"]["receipt"]["schedule"]
    assert trace["state"]["interval"] == 5
    assert schedule["rule"]["interval_seconds"] == 5
    assert datetime.fromisoformat(schedule["rule"]["until"]) <= (
        datetime.fromisoformat(trace["scheduled"]["at"]) + timedelta(minutes=5)
    )
    current = {"kind": "ping", "schedule_id": schedule["id"]}
    assert (
        await viewer.patch("/call", json={**current, "action": "snooze"})
    ).status_code == 400
    assert (
        await viewer.patch("/call", json={**current, "action": "pause"})
    ).status_code == 202
    listing = (await viewer.post("/schedules")).json()
    [paused] = listing["schedules"]
    assert paused["paused"] and paused["id"] == schedule["id"]
    assert listing["request"] == {"topic": trace["listening"]["topic"]}
    assert (await viewer.request("DELETE", "/call", json=current)).status_code == 202

    # An old tab must not be able to cancel a replacement ping.
    assert (await viewer.post("/call", json={"kind": "ping"})).status_code == 202
    assert (await viewer.request("DELETE", "/call", json=current)).status_code == 409
    assert (
        await viewer.request("DELETE", "/call", json={"kind": "ping"})
    ).status_code == 400
    [replacement] = (await viewer.post("/schedules")).json()["schedules"]
    assert replacement["id"] != schedule["id"]
    assert not replacement["paused"]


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
        await expect(page.get_by_text("Subscribed to schedule.fired")).to_be_visible()
        assert await page.locator("aside img").evaluate("img => img.naturalWidth > 0")

        async def inspect(stage):
            row = page.locator(f"details[data-stage='{stage}']").last
            await row.locator("summary").click()
            raw = row.locator("pre")
            await expect(raw).to_be_visible()
            return json.loads(await raw.inner_text())

        note = "Review <build 284> & compare staging metrics."
        await page.get_by_label("Note to self").fill(note)
        await page.get_by_label("Wake-up delay").select_option("10")
        await page.get_by_role("button", name="Wake me in 10s").click()
        await expect(page.locator("#wakeStatus")).to_be_visible(timeout=30000)
        assert await page.locator("#wakeTime").inner_text()
        scheduled = await inspect("scheduled")
        schedule = scheduled["receipt"]["schedule"]
        assert schedule["note"] == note

        # Reloading the observer should reattach to the same agent.
        await page.reload()
        await expect(page.locator("#wakeStatus")).to_be_visible()
        await page.evaluate(
            "document.addEventListener('ring', () => { window.rings = (window.rings ?? 0) + 1 })"
        )
        await expect(page.locator("#proof")).to_be_visible(timeout=35000)
        assert await page.evaluate("window.rings") == 1
        await expect(page.locator("#memo")).to_have_text(note)
        received = await inspect("received")
        assert received["event"]["data"]["schedule_id"] == schedule["id"]
        assert datetime.fromisoformat(scheduled["at"]) < datetime.fromisoformat(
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
        await page.get_by_label("Wake-up delay").select_option("30")
        await page.get_by_role("button", name="Wake me in 30s").click()
        await expect(page.locator("#wakeStatus")).to_be_visible(timeout=30000)
        before = (await inspect("scheduled"))["receipt"]["schedule"]
        await page.get_by_role("button", name="Snooze for 10 more seconds").click()
        after = (await inspect("updated"))["receipt"]["schedule"]
        assert after["id"] == before["id"]
        assert datetime.fromisoformat(after["next_at"]) == datetime.fromisoformat(
            before["next_at"]
        ) + timedelta(seconds=10)
        await page.get_by_role("button", name="Cancel").click()
        await expect(page.get_by_text("Wake-up cancelled")).to_be_visible()
        assert list(receipt.parent.glob("*.json")) == [receipt]
        assert not errors
        await browser.close()


async def test_chrome_keeps_the_handoff_in_its_own_tab(chrome, viewer):
    """A first-time viewer meets one agent. The second scenario adds the other roles."""
    async with chrome.async_playwright() as driver:
        browser = await driver.chromium.launch(channel="chrome")
        page = await browser.new_page(viewport={"width": 1200, "height": 825})
        errors = []
        page.on("pageerror", errors.append)
        await page.goto(str(viewer.base_url))
        expect = chrome.expect
        body = page.locator("body")
        roles = re.compile("caller|worker", re.IGNORECASE)
        await page.get_by_label("Wake-up delay").select_option("5")
        await page.get_by_role("button", name="Wake me in 5s").click()
        await expect(page.locator("#wakeStatus")).to_contain_text("Asleep")
        await expect(page.get_by_text("Agent asleep")).to_be_visible()
        await expect(page.get_by_text("Agent awake")).to_be_visible(timeout=15000)
        await expect(page.locator("#memo")).to_have_text(
            "Check the error rate for build 284."
        )
        await expect(body).not_to_contain_text(roles)
        await page.get_by_role("button", name="Details").click()
        await expect(page.locator("details[data-stage=saved] pre")).to_be_visible()
        await expect(body).not_to_contain_text(roles)
        await page.get_by_role("button", name="Summary").click()

        await page.get_by_role("button", name="Handoff").click()
        await expect(page.get_by_text("Agent awake")).to_have_count(0)
        await expect(page.locator("#proof")).to_be_hidden()
        await expect(page.locator("#ping")).to_be_hidden()
        await page.reload()
        await expect(page.locator("#connection.live")).to_be_visible()
        await page.get_by_label("Note for the worker").fill("Review metrics.")
        await page.get_by_label("Wake-up delay").select_option("8")
        await page.get_by_role("button", name="Wake the worker in 8s").click()
        await expect(page.get_by_text("Caller exited")).to_be_visible(timeout=15000)
        await expect(page.get_by_text("Worker received the wake-up")).to_be_visible(
            timeout=20000
        )
        await expect(page.locator("#memo")).to_have_text("Review metrics.")

        await page.get_by_role("button", name="One agent").click()
        await expect(page.get_by_text("Agent awake")).to_be_visible()
        await expect(body).not_to_contain_text(roles)
        assert not errors
        await browser.close()


async def test_chrome_overlapping_wake_and_pings_share_a_live_agent(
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
            await chrome.expect(tab.locator("#connection.live")).to_be_visible()
        expect = chrome.expect
        await other.get_by_label("Note to self").fill("Check deployment.")
        await other.get_by_role("button", name="Ping every 5s").click()
        await expect(page.locator("#pingStatus")).to_be_visible(timeout=30000)
        await other.close()
        await page.get_by_label("Note to self").fill("Review metrics.")
        await page.get_by_label("Wake-up delay").select_option("10")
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
        pings = [r["data"] for r in records if r["data"]["note"] == "Check deployment."]
        assert len(pings) == 2 and pings[0]["schedule_id"] == pings[1]["schedule_id"]
        assert not errors
        await browser.close()


@pytest.mark.skipif(os.name != "posix", reason="POSIX process groups")
async def test_ctrl_c_cleans_up_only_the_viewer_schedules(tmp_path, monkeypatch):
    monkeypatch.delenv("CRONCIERGE_TOKEN", raising=False)
    cancel = SQLiteBook.cancel

    def slow_cancel(book, schedule_id):
        # A real server may need longer than subprocess.run's SIGINT grace.
        time.sleep(0.35)
        return cancel(book, schedule_id)

    monkeypatch.setattr(SQLiteBook, "cancel", slow_cancel)
    async with (
        serve(create_server(tmp_path / "external.db").http_app()) as (base, _),
        Client(base + "/mcp") as owner,
    ):
        original = await owner.call_tool(
            "create_schedule", {"name": "other project", "when": "in 30m"}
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
                ping = next(s for s in snapshot if s["name"] == "Ping")
                (
                    await http.patch(
                        "/call",
                        json={
                            "kind": "ping",
                            "schedule_id": ping["id"],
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
            after = await owner.call_tool("list_schedules", {})
            assert after.structured_content["result"] == [
                original.structured_content["schedule"]
            ]
        finally:
            if demo.returncode is None:
                demo.terminate()
                await demo.wait()
