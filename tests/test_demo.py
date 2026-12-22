"""Exercise the actual viewer and subprocesses using only loopback sockets."""

import asyncio
import json
import re
import sys
from datetime import datetime
from pathlib import Path

import httpx
import pytest

DEMO = Path(__file__).parents[1] / "demo.py"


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
        assert demo.stdout is not None
        async with asyncio.timeout(70):
            while line := await demo.stdout.readline():
                if match := re.search(r"Open (http://127\.0\.0\.1:\d+)", line.decode()):
                    url = match[1]
                    break
            else:
                pytest.fail("The demo exited before publishing the viewer URL.")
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
        (await viewer.get("/bell.svg"))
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
    schedule = trace["exit"]["receipt"]["schedule"]
    event = trace["received"]["event"]
    assert datetime.fromisoformat(trace["exit"]["at"]) < datetime.fromisoformat(
        schedule["next_at"]
    )
    assert event["data"]["schedule_id"] == schedule["id"]
    assert event["data"]["note"] == note
    assert event["data"]["context"] == trace["caller"]["request"]["context"]
    assert event["eventId"] == trace["saved"]["event_id"]
    [path] = (tmp_path / ".croncierge" / "demo").glob("*.json")
    assert Path(trace["saved"]["path"]) == path
    assert json.loads(path.read_text()) == event


async def test_viewer_cancels_a_pending_call_on_the_actual_scheduler(viewer, tmp_path):
    params = {"note": "Cancel this review", "seconds": 30}
    assert (await viewer.post("/call", json=params)).status_code == 202
    trace = await wait_for(viewer, "exit")
    assert (await viewer.post("/call", json=params)).status_code == 409
    assert (await viewer.delete("/call")).status_code == 202
    cancelled = await wait_for(viewer, "cancelled")
    assert (
        cancelled["cancelled"]["schedule_id"]
        == trace["exit"]["receipt"]["schedule"]["id"]
    )
    assert "received" not in cancelled and "saved" not in cancelled
    assert not list(tmp_path.rglob("*.json"))


@pytest.fixture
def chrome():
    return pytest.importorskip(
        "playwright.async_api",
        reason="Run with uv run --group browser pytest to include Chrome.",
    )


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
        await chrome.expect(page.get_by_text("Live on localhost")).to_be_visible()
        await chrome.expect(
            page.get_by_text("Both servers are listening")
        ).to_be_visible()
        assert await page.locator("aside img").evaluate("img => img.naturalWidth > 0")

        async def inspect(stage):
            row = page.locator(f"details[data-stage='{stage}']")
            await row.locator("summary").click()
            raw = row.locator("pre")
            await chrome.expect(raw).to_be_visible()
            return json.loads(await raw.inner_text())

        note = "Review <build 284> & compare staging metrics."
        await page.get_by_label("Note for the worker").fill(note)
        await page.get_by_label("Call back in").fill("12")
        await page.get_by_role("button", name="Schedule a callback").click()
        await chrome.expect(page.locator("#status")).to_have_text(
            "The caller has exited", timeout=30000
        )
        assert await page.locator("#countdown").inner_text()
        exited = await inspect("exit")
        assert exited["code"] == 0
        schedule = exited["receipt"]["schedule"]
        assert schedule["note"] == note
        assert await page.get_by_text("Push stream opened").is_visible()

        # Reloading the observer should reattach to the same worker.
        await page.reload()
        await chrome.expect(page.locator("#proof")).to_be_visible(timeout=35000)
        await chrome.expect(page.locator("#memo")).to_have_text(note)
        received = await inspect("received")
        assert received["event"]["data"]["schedule_id"] == schedule["id"]
        assert datetime.fromisoformat(exited["at"]) < datetime.fromisoformat(
            received["at"]
        )
        [receipt] = (tmp_path / ".croncierge" / "demo").glob("*.json")
        assert await page.locator("#path").get_attribute("title") == str(receipt)
        assert json.loads(receipt.read_text()) == received["event"]

        await page.set_viewport_size({"width": 390, "height": 844})
        assert await page.evaluate("document.documentElement.scrollWidth <= innerWidth")
        await page.get_by_label("Call back in").fill("30")
        await page.get_by_role("button", name="Schedule another call").click()
        await page.get_by_role("button", name="Cancel this call").click()
        await chrome.expect(
            page.get_by_text("Cancelled before delivery")
        ).to_be_visible()
        await chrome.expect(page.locator("#proof")).to_be_hidden()
        assert list(receipt.parent.glob("*.json")) == [receipt]
        assert not errors
        await browser.close()
