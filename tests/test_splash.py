"""The splash screen, as printed by a server in a terminal."""

import io

import fastmcp
import pytest
from fastmcp import FastMCP
from rich.console import Console
from support import build_server

from croncierge import Clocks, CodeMonitors, Croncierge, _splash

ADDRESS = "http://127.0.0.1:8765/mcp"


def printed(*, encoding="utf-8", dagster=None, **options):
    raw = io.BytesIO()
    file = io.TextIOWrapper(raw, encoding=encoding)
    console = Console(file=file, legacy_windows=False, **options)
    _splash.show(ADDRESS, dagster, console=console)
    file.flush()
    return raw.getvalue().decode(encoding)


@pytest.fixture
def shown(monkeypatch):
    """The addresses on each splash screen shown, without serving anything."""
    addresses = []

    async def serve(self, show_banner=True, *args, **kwargs):
        assert not show_banner  # FastMCP's own banner stays off

    monkeypatch.setattr(FastMCP, "run_http_async", serve)
    monkeypatch.setattr(_splash, "show", lambda *shown: addresses.append(shown))
    monkeypatch.setattr("croncierge.server.ui_port", lambda: None)
    return addresses


def test_terminal_shows_the_bell_and_address():
    text = printed(force_terminal=True, color_system=None, width=80)
    assert _splash.BELL.splitlines()[-1].strip() in text
    assert ADDRESS in text
    assert max(map(len, text.splitlines())) <= 80


def test_log_file_stays_clean():
    assert printed(force_terminal=False, width=80) == ""


@pytest.mark.parametrize(
    "options", [{"width": 40}, {"width": 80, "encoding": "cp1252"}]
)
def test_terminal_that_cannot_fit_the_bell_still_shows_the_address(options):
    text = printed(force_terminal=True, color_system=None, **options)
    assert "█" not in text
    assert ADDRESS in text


async def test_server_shows_its_address(tmp_path, shown):
    server = build_server(tmp_path / "agenda.db")
    await server.run_async(transport="http", host="0.0.0.0", port=9000)
    assert shown == [("http://127.0.0.1:9000/mcp", None)]


async def test_fastmcp_setting_hides_it(tmp_path, monkeypatch, shown):
    monkeypatch.setattr(fastmcp.settings, "show_server_banner", False)
    server = build_server(tmp_path / "agenda.db")
    await server.run_async(transport="http")
    await server.run_http_async(show_banner=False)
    assert shown == []


def test_terminal_shows_where_dagster_is():
    options = {"force_terminal": True, "color_system": None, "width": 80}
    assert "http://127.0.0.1:3000" in printed(
        dagster="http://127.0.0.1:3000", **options
    )
    assert "Dagster" not in printed(**options)


async def test_server_shows_dagster_only_with_monitors(tmp_path, monkeypatch, shown):
    monkeypatch.setattr("croncierge.server.ui_port", lambda: 3000)
    for name, plugins in (("web", [CodeMonitors()]), ("clocks", [Clocks()])):
        server = Croncierge(tmp_path / f"{name}.db", plugins=plugins)
        await server.run_async(transport="http")
    assert [dagster for _, dagster in shown] == ["http://127.0.0.1:3000", None]
