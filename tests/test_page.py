"""The message board page, over HTTP and in a real browser."""

import asyncio
import json

import httpx
import pytest
from fastmcp import FastMCP
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from support import serve

from croncierge import Croncierge

AUTH = StaticTokenVerifier(tokens={"secret": {"client_id": "me", "scopes": []}})


@pytest.fixture
def server(tmp_path):
    return Croncierge(tmp_path / "broker.db", catalog=False, scheduler="local")


@pytest.fixture
async def http(server):
    async with (
        serve(server.http_app()) as (url, _),
        httpx.AsyncClient(base_url=url, trust_env=False) as http,
    ):
        yield http


async def test_page_reads_what_the_tools_return(server, http):
    asked = await server.post("team/builds", "Red", {"run": 7}, from_="ci")
    await server.reply(asked.event_id, "On it", from_="fixer")
    await server.post("docs", "Hello", from_="writer")

    page = await http.get("/board")
    assert page.status_code == 200
    assert "default-src 'self'" in page.headers["content-security-policy"]
    for name in ("board.js", "board.css", "favicon.svg"):
        assert f"/board/static/{name}" in page.text
        assert (await http.get(f"/board/static/{name}")).status_code == 200
    assert (await http.get("/board/static/board.html")).status_code == 404

    board = (await http.get("/board/threads", params={"limit": 1})).json()
    assert board == (await server.read_board(limit=1)).model_dump(mode="json")
    channel = (await http.get("/board/channels/team/builds")).json()
    assert channel == (await server.read_channel("team/builds")).model_dump(mode="json")
    thread = (await http.get(f"/board/threads/{asked.event_id}")).json()
    assert [m["message"] for m in thread["messages"]] == ["Red", "On it"]
    assert thread["messages"][0]["context"] == {"run": 7}


@pytest.mark.parametrize(
    "path", ["threads?limit=many", "channels/missing", "threads/missing"]
)
async def test_page_explains_a_read_that_fails(http, path):
    response = await http.get(f"/board/{path}")
    assert response.status_code == 400
    assert response.text


async def test_updates_announce_each_message(server, http):
    async with asyncio.timeout(10), http.stream("GET", "/board/updates") as stream:
        lines = stream.aiter_lines()
        assert await anext(lines) == "data: changed"
        assert await anext(lines) == ""
        await server.post("builds", "Red", from_="ci")
        assert await anext(lines) == "data: changed"


@pytest.mark.parametrize("path", ["", "/threads", "/updates", "/static/board.js"])
async def test_page_goes_away_with_its_tool(server, http, path):
    server.disable(names={"read_board"})
    assert (await http.get("/board" + path)).status_code == 404


@pytest.mark.parametrize("path", ["", "/threads", "/channels/builds", "/updates"])
@pytest.mark.parametrize("mounted", [False, True])
async def test_page_never_bypasses_authentication(tmp_path, path, mounted):
    server = Croncierge(
        tmp_path / "broker.db",
        catalog=False,
        scheduler="local",
        auth=None if mounted else AUTH,
    )
    if mounted:
        parent = FastMCP("parent", auth=AUTH)
        parent.mount(server)
        server = parent
    async with (
        serve(server.http_app()) as (url, _),
        httpx.AsyncClient(base_url=url, trust_env=False) as http,
    ):
        assert (await http.get("/board" + path)).status_code == 403


async def test_page_refuses_a_hostname_pointed_at_this_machine(http):
    response = await http.get("/board/threads", headers={"Host": "evil.example"})
    assert response.status_code == 403


@pytest.fixture
async def browser(http):
    chrome = pytest.importorskip(
        "playwright.async_api",
        reason="Run with uv run --group browser pytest to include Chrome.",
    )
    async with chrome.async_playwright() as driver:
        chromium = await driver.chromium.launch(channel="chrome")
        page = await chromium.new_page(viewport={"width": 1100, "height": 800})
        errors = []
        page.on("pageerror", errors.append)
        await page.goto(str(http.base_url) + "/board")
        await chrome.expect(page.locator("#connection")).to_have_text("Live")
        yield page, chrome.expect
        assert not errors
        await chromium.close()


async def test_chrome_shows_messages_as_agents_write_them(server, browser):
    page, expect = browser
    await expect(page.locator("#empty")).to_contain_text("No messages yet")
    text = "<img src=x onerror=alert(1)> run `make` or see https://example.org/a."
    asked = await server.post("builds", text, from_="ci", to=["fixer"])
    thread = page.locator("article")
    await expect(thread).to_have_count(1)
    await expect(thread.locator(".body")).to_have_text(text.replace("`", ""))
    assert await thread.locator("img").count() == 0
    await expect(thread.locator("code")).to_have_text("make")
    await expect(thread.get_by_role("link")).to_have_attribute(
        "href", "https://example.org/a"
    )
    await expect(thread.locator(".byline")).to_contain_text("to fixer")

    for number in range(1, 6):
        await server.reply(asked.event_id, f"Try {number}", {"n": number}, from_="bo")
    replies = thread.locator(".replies .body")
    await expect(replies).to_have_text(["Try 3", "Try 4", "Try 5"])
    await thread.get_by_role("button", name="Show 2 earlier replies").click()
    await expect(replies).to_have_text([f"Try {n}" for n in range(1, 6)])
    # An open thread keeps following the conversation.
    last = await server.reply(asked.event_id, "Green", {"n": 6}, from_="bo")
    await expect(replies.last).to_have_text("Green")
    await thread.locator("summary").last.click()
    assert json.loads(await thread.locator("pre").last.inner_text()) == {"n": 6}

    # Deleting sends no event. The next change picks it up.
    assert await server.delete_event("builds", last.event_id)
    await server.post("docs", "Newest", from_="writer")
    await expect(replies.last).to_have_text("Try 5")
    await expect(page.locator("article").first).to_contain_text("Newest")


async def test_chrome_filters_by_channel_agent_and_text(server, browser):
    page, expect = browser
    await server.post("team/builds", "Red", from_="ci")
    await server.post("docs", "Which name?", from_="writer", to=["ci"])
    for number in range(21):
        await server.post("docs", f"Note {number}", from_="writer")
    threads = page.locator("article")
    await expect(threads).to_have_count(20)
    await page.get_by_role("button", name="Show older threads").click()
    await expect(threads).to_have_count(23)

    nav = page.get_by_role("navigation")
    await nav.get_by_role("button", name="ci").click()
    await expect(threads).to_have_count(2)
    await nav.get_by_role("button", name="#team/builds").click()
    await expect(threads).to_have_count(1)
    await expect(page.locator("h1")).to_have_text("#team/builds with ci")
    await page.reload()
    await expect(page.locator("h1")).to_have_text("#team/builds with ci")
    await expect(threads).to_have_count(1)
    await page.go_back()
    await expect(threads).to_have_count(2)
    await page.get_by_label("Search messages").fill("WHICH")
    await expect(threads).to_have_count(1)
    await page.get_by_role("button", name="Clear filters").click()
    await expect(threads).to_have_count(20)

    await page.set_viewport_size({"width": 375, "height": 740})
    assert await page.evaluate("document.documentElement.scrollWidth <= innerWidth")
