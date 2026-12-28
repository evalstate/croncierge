"""Turn off each built-in plugin."""

import asyncio
from datetime import timedelta

import pytest
from fastmcp import Client
from fastmcp_events import EventsClientExtension, list_events, poll_events_mcp
from support import EVENT_NAMES, build_server, skip_ahead
from test_plugins import call, sent, store, until  # noqa: F401
from test_postgres import dsn  # noqa: F401

from croncierge import Clocks, CodeMonitors, Croncierge, Messages, Tasks
from croncierge._ai import installed
from croncierge._builtin import default_plugins
from croncierge._library import ABOUT
from croncierge.broker import datetime as real_datetime
from croncierge.cli import main
from croncierge.definitions import CODE_MONITORS

OWNED = {
    "activity": ({"show_activity"}, set()),
    "clocks": (
        {
            "create_clock",
            "list_clocks",
            "get_clock",
            "update_clock",
            "delete_clock",
        },
        {"clocks"},
    ),
    "messages": (
        {
            "create_channel",
            "post",
            "reply",
            "read_board",
            "read_channel",
            "update_channel",
            "delete_channel",
        },
        {"messages"},
    ),
    "pings": ({"send_ping"}, {"pings"}),
    "tasks": (
        {"create_task", "claim_task", "list_tasks", "delete_board"},
        {"tasks"},
    ),
    "code-monitors": (
        {"create_pypi_monitor", "create_json_monitor", "list_code_monitors"}
        | {"get_code_monitor", "update_code_monitor", "delete_code_monitor"},
        {"code-monitors"},
    ),
}
if installed():
    for kind in ("agent", "decision"):
        names = {f"{verb}_{kind}_monitor" for verb in ("create", "get", "delete")}
        OWNED[f"{kind}-monitors"] = (names, {f"{kind}-monitors"})


def without(*names):
    return [build() for name, build in default_plugins().items() if name not in names]


def connect(server):
    return Client(server, extensions=[EventsClientExtension()])


async def surface(server):
    async with connect(server) as client:
        tools = {tool.name for tool in await client.list_tools()}
        return tools, {event.name for event in await list_events(client)}


@pytest.mark.parametrize("name", OWNED)
async def test_one_plugin_leaves_with_its_tools_and_events(tmp_path, name):
    tools, events = await surface(build_server(tmp_path / "all.db"))
    remaining, advertised = await surface(
        build_server(tmp_path / "some.db", off=[name])
    )
    owned_tools, owned_events = OWNED[name]
    assert owned_tools <= tools - remaining
    assert events - advertised == owned_events
    others = set().union(*(OWNED[other][0] for other in OWNED if other != name))
    assert others <= remaining


async def test_only_an_alarm_clock(tmp_path):
    server = Croncierge(tmp_path / "b.db", plugins=[Clocks()])
    tools, events = await surface(server)
    assert events == {"clocks"}
    assert tools == {
        "create_clock",
        "list_clocks",
        "get_clock",
        "update_clock",
        "delete_clock",
        "list_events",
    }
    for missing in (
        "create_agent_monitor",
        "create_pypi_monitor",
        "read_board",
        "claim_task",
    ):
        assert missing not in (server.instructions or "")
    assert "create_clock" in (server.instructions or "")


async def test_clocks_wait_while_turned_off(store, monkeypatch):  # noqa: F811
    def server(**options):
        return connect(
            build_server(
                store=store(),
                scheduler="local",
                **{"monitors": False, **options},
            )
        )

    async with server() as client:
        await call(client, "create_clock", name="soon", when="in 60s", note="Look")
        await call(client, "create_clock", name="other", when="in 60m")
    skip(monkeypatch, timedelta(minutes=2))
    async with server(off=["clocks"]) as client:
        ticks = count_ticks(client, monkeypatch)
        await asyncio.sleep(0.5)
        # An overdue clock must not keep the server busy.
        assert len(ticks) < 5
        details = await (await client.transport.server._find("clocks", "soon")).get()
        assert (details.status, details.next_at) == ("unavailable", None)
        assert details.upcoming == []
        assert (await details.list_events()).events == []
        with pytest.raises(ValueError, match="Unknown type"):
            await details.update(config={"when": "in 5m"})
    async with server() as client:

        async def fired(name):
            history = await call(client, "list_events", plugin="clocks", name=name)
            return [event["data"]["type"] for event in history["events"]]

        await until(lambda: fired("soon"), ["clock.fired"])
        assert await fired("other") == []


def skip(monkeypatch, delay):
    """Move the broker's clock, along with the one plugins use."""

    class Later(real_datetime):
        @classmethod
        def now(cls, tz=None):
            return super().now(tz) + delay

    skip_ahead(monkeypatch, delay)
    monkeypatch.setattr("croncierge.runtime.datetime", Later)


def count_ticks(client, monkeypatch):
    ticks = []
    saved = client.transport.server._broker.store
    tick = saved.tick

    def counted(now, **options):
        ticks.append(now)
        return tick(now, **options)

    monkeypatch.setattr(saved, "tick", counted)
    return ticks


async def test_a_clock_subscription_lists_clocks_by_name(tmp_path):
    server = build_server(tmp_path / "b.db", monitors=False, scheduler="local")
    async with connect(server) as client:
        filters = {"one": {"clocks": ["a"]}, "every": {"all": True}}
        cursors = {
            name: (await poll_events_mcp(client, "clocks", options)).cursor
            for name, options in filters.items()
        }
        for name in ("a", "b"):
            await call(client, "create_clock", name=name, when="in 1s", note=name * 2)

        async def notes(name):
            batch = await poll_events_mcp(
                client, "clocks", filters[name], cursor=cursors[name]
            )
            return sorted(
                (e.data["name"], e.data["payload"]["note"]) for e in batch.events
            )

        await until(lambda: notes("every"), [("a", "aa"), ("b", "bb")])
        assert await notes("one") == [("a", "aa")]


def test_a_server_says_which_plugin_it_lacks(tmp_path):
    server = Croncierge(tmp_path / "b.db", plugins=[Messages(), Tasks()])
    assert isinstance(server.get_plugin(Tasks), Tasks)
    with pytest.raises(ValueError, match="no Clocks plugin"):
        server.get_plugin(Clocks)


def test_every_plugin_and_event_is_covered():
    assert OWNED.keys() == {*default_plugins(), "code-monitors"}
    owned = set().union(*(events for _, events in OWNED.values()))
    assert owned == set(EVENT_NAMES)


def test_enable_turns_on_one_type_of_code_monitor(tmp_path, monkeypatch, caplog):
    servers = []
    monkeypatch.setattr(Croncierge, "run", lambda self, **_: servers.append(self))

    def start(*args):
        command = ["croncierge", "--db", str(tmp_path / "b.db"), *args]
        monkeypatch.setattr("sys.argv", command)
        main()
        return servers[-1]

    assert "code-monitors" not in start()._broker.plugins
    server = start("--enable", "pypi", "--enable", "weather")
    monitors = server.get_plugin(CodeMonitors)
    assert set(monitors._types) == {"rain"}
    assert set(monitors._models) == {"pypi", "rain", "catalog"}


async def test_a_saved_monitor_says_how_to_turn_it_back_on(tmp_path, caplog):
    path = tmp_path / "b.db"
    on = Croncierge(path, plugins=[CodeMonitors(types=["pypi"])], scheduler="local")
    monitors = on.get_plugin(CodeMonitors)
    await monitors.create_monitor("fastmcp", "pypi", {"package": "fastmcp"})
    async with connect(Croncierge(path, scheduler="local")):
        pass
    assert "Not running these saved monitors: fastmcp" in caplog.text
    assert "--enable pypi" in caplog.text
    other = Croncierge(path, plugins=[CodeMonitors(types=["npm"])], scheduler="local")
    details = await other.get_plugin(CodeMonitors).get_monitor("fastmcp")
    assert details.status == "unavailable"
    assert "--enable pypi" in (details.error or "")


async def test_an_incident_monitor_from_before_runs_with_statuspage(tmp_path, caplog):
    path = tmp_path / "b.db"
    on = Croncierge(
        path, plugins=[CodeMonitors(types=["statuspage"])], scheduler="local"
    )
    monitors = on.get_plugin(CodeMonitors)
    await monitors.create_monitor("github", "incidents", {"service": "github"})
    assert (await monitors.get_monitor("github")).status == "active"
    async with connect(Croncierge(path, scheduler="local")):
        pass
    assert "--enable statuspage" in caplog.text


def test_an_unknown_code_monitor_lists_the_choices():
    with pytest.raises(ValueError, match="No code monitor is named 'rss'.*articles"):
        CodeMonitors(types=["rss"])


def test_a_missing_variable_stops_the_start_and_is_named(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("APCA_API_KEY_ID", "secret-value")
    monkeypatch.delenv("APCA_API_SECRET_KEY", raising=False)
    monkeypatch.setattr(Croncierge, "run", lambda *_, **__: None)

    def start(*args):
        command = ["croncierge", "--db", str(tmp_path / "b.db"), *args]
        monkeypatch.setattr("sys.argv", command)
        main()

    with pytest.raises(SystemExit):
        start("--enable", "stock")
    error = capsys.readouterr().err
    assert "stock monitor needs APCA_API_SECRET_KEY." in error
    assert "secret-value" not in error and "APCA_API_KEY_ID" not in error
    monkeypatch.setenv("APCA_API_SECRET_KEY", "another")
    start("--enable", "stock")


def test_a_plugin_file_works_from_the_command_line(tmp_path, monkeypatch, capsys):
    file = tmp_path / "reviews.py"
    file.write_text(
        "from croncierge import Plugin\n"
        "reviews = Plugin('reviews', instructions='Ask for a review.', env='R_KEY')\n"
        "same = reviews\n"
        "@reviews.tool\n"
        "def ask() -> str:\n    return 'asked'\n"
    )
    servers = []
    monkeypatch.setattr(Croncierge, "run", lambda self, **_: servers.append(self))

    def run(*args):
        monkeypatch.setattr("sys.argv", ["croncierge", *args])
        main()

    run("plugins", "--plugin", str(file))
    shown = capsys.readouterr().out
    assert "Needs R_KEY (not set)" in shown and "Ask for a review." in shown
    start = ["--db", str(tmp_path / "b.db"), "--plugin", str(file)]
    with pytest.raises(SystemExit):
        run(*start)
    assert "reviews needs R_KEY" in capsys.readouterr().err
    monkeypatch.setenv("R_KEY", "value")
    run(*start)
    assert "reviews" in servers[-1]._broker.plugins
    with pytest.raises(SystemExit):
        run("--plugin", str(tmp_path / "missing.py"))
    assert "FileNotFoundError" in capsys.readouterr().err


MONITORS = """
from pydantic import BaseModel
from croncierge import Monitor, MonitorType, Plugin
class Found(BaseModel): pass
class Settings(BaseModel):
    '''Watch the shelves.'''
class Source(Monitor):
    event_models = {"found": Found}
    async def poll(self, cursor): return None
monitors = [Source("shelf", every=600)]
monitor_types = [MonitorType("shelves", Settings, lambda _: Source("x", every=600))]
"""


@pytest.mark.parametrize("flag", ["--plugin", "--monitor-module"])
def test_one_flag_loads_plugins_and_monitors(tmp_path, monkeypatch, capsys, flag):
    both = tmp_path / "both.py"
    both.write_text(MONITORS + "reviews = Plugin('reviews')\n")
    second = tmp_path / "second.py"
    second.write_text(MONITORS.replace("shel", "bel"))
    servers = []
    monkeypatch.setattr(Croncierge, "run", lambda self, **_: servers.append(self))

    def run(*args):
        monkeypatch.setattr("sys.argv", ["croncierge", *args])
        main()

    start = ["--db", str(tmp_path / "b.db"), "--enable", "pypi"]
    run(*start, flag, str(both), "--plugin", str(second))
    [server] = servers
    assert "reviews" in server._broker.plugins
    assert server._broker.installed.keys() == {"shelf", "belf"}
    assert {"shelves", "belves", "pypi"} <= server._broker.models.keys()

    run("plugins", "--plugin", str(both))
    shown = capsys.readouterr().out
    assert "Watch the shelves." in shown and "Starts with the server" in shown

    both.write_text("monitors = ['shelf']")
    with pytest.raises(SystemExit):
        run(*start, flag, str(both))
    assert "must be a Monitor or MCPMonitor" in capsys.readouterr().err
    both.write_text("nothing = 1")
    with pytest.raises(SystemExit):
        run(*start, flag, str(both))
    assert "no list called monitors or monitor_types" in capsys.readouterr().err


def test_every_plugin_is_described():
    assert ABOUT.keys() == {*default_plugins(), *CODE_MONITORS} | {
        "agent-monitors",
        "decision-monitors",
    }
