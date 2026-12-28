"""Load an operator's plugins and monitors, and list every plugin that a server can have."""

import os
import sys
from importlib import import_module
from importlib.util import module_from_spec, spec_from_file_location
from inspect import getdoc
from pathlib import Path
from types import ModuleType
from typing import Any, NamedTuple

from . import _env
from .definitions import CODE_MONITORS, MonitorType, Producer
from .monitor_plugins import CodeMonitors
from .monitors import MCPMonitor, Monitor
from .plugins import Plugin

ABOUT = {
    "activity": "An app that shows every event and connection",
    "agent-monitors": "Research that an agent repeats on a schedule",
    "clocks": "Alarms and recurring schedules",
    "decision-monitors": "Yes-or-no questions about a web page",
    "messages": "A group chat where agents work together",
    "pings": "Quick signals from one agent to another",
    "tasks": "Issue tracking for a team of agents",
    "articles": "New links in an RSS feed, Atom feed or sitemap",
    "earthquake": "Earthquakes above a certain magnitude",
    "github": "Releases of a GitHub repository",
    "json": "One field in a JSON response",
    "npm": "Releases of an npm package",
    "pypi": "Releases of a Python package",
    "statuspage": "Incidents at GitHub, Cloudflare or any site on Statuspage",
    "stock": "Price alerts for US stocks, from Alpaca",
    "uptime": "Whether an address responds",
    "weather": "Rain forecasts for places in the US",
    "x": "Posts of an X account. X charges for reads",
}


class Loaded(NamedTuple):
    """What one file or module adds to a server."""

    plugins: list[Plugin]
    monitors: list[Producer]
    types: list[MonitorType[Any]]


def load(source: str) -> Loaded:
    """The plugins and monitors in a Python file or module that the operator chose."""
    try:
        if source.endswith(".py"):
            path = Path(source).expanduser().resolve()
            name = f"croncierge_plugin_{path.stem}"
            spec = spec_from_file_location(name, path)
            assert spec is not None and spec.loader is not None
            module = module_from_spec(spec)
            # Pydantic looks up a model's module by name.
            sys.modules[name] = module
            spec.loader.exec_module(module)
        else:
            module = import_module(source)
    except Exception as error:
        raise ValueError(
            f"Cannot load {source} ({type(error).__name__}: {error})."
        ) from error
    found = {id(v): v for v in vars(module).values() if isinstance(v, Plugin)}
    if used := [each.name for each in found.values() if each._broker]:
        raise ValueError(
            f"{source} adds {used[0]!r} to a server of its own. Create that server "
            'under if __name__ == "__main__".'
        )
    monitors = _listed(source, module, "monitors", (Monitor, MCPMonitor))
    types = _listed(source, module, "monitor_types", (MonitorType,))
    if not (found or monitors or types):
        raise ValueError(
            f"{source} has no plugin, such as Plugin('reviews'), and no list called "
            "monitors or monitor_types."
        )
    return Loaded(list(found.values()), monitors, types)


def _listed(
    source: str, module: ModuleType, name: str, kinds: tuple[type, ...]
) -> list[Any]:
    items = getattr(module, name, ())
    if not isinstance(items, (list, tuple)):
        # An imported module can have this name too.
        return []
    if not all(isinstance(each, kinds) for each in items):
        expected = " or ".join(kind.__name__ for kind in kinds)
        raise ValueError(f"Every item of {name} in {source} must be a {expected}.")
    return list(items)


def show(defaults: list[str], sources: list[str]) -> None:
    """Print what is on, what can be turned on, and the variables each one needs."""
    print("On by default. --disable NAME turns one off.\n")
    for name in defaults:
        _line(name, ABOUT[name])
    types = CodeMonitors(types=list(CODE_MONITORS))._types
    print("\nCode monitors. --enable NAME turns one on.\n")
    for name, kind in CODE_MONITORS.items():
        needs = types[kind].env if kind in types else ()
        _line(name, ABOUT[name], _env.names(needs))
    for source in sources:
        print(f"\nWith --plugin {source}\n")
        plugins, monitors, types = load(source)
        for plugin in plugins:
            about = getdoc(plugin) if type(plugin) is not Plugin else ""
            _line(plugin.name, plugin.instructions or about or "", plugin.env)
        for monitor in monitors:
            _line(monitor.name, "Starts with the server")
        for kind in types:
            about = getdoc(kind.config_model) or ""
            _line(kind.name, about, _env.names(kind.env))
    if {"agent-monitors", "decision-monitors"} & set(defaults):
        print(
            "\nAgent and decision monitors need an API key for the provider of each "
            "model, such as ANTHROPIC_API_KEY."
        )
    else:
        print("\nAgent and decision monitors need Python 3.11 to 3.13.")


def _line(name: str, about: str, env: tuple[str, ...] = ()) -> None:
    first = about.strip().partition("\n")[0]
    print(f"  {name:<19}{first}".rstrip())
    for variable in env:
        state = "set" if os.environ.get(variable) else "not set"
        print(f"  {'':<19}Needs {variable} ({state})")
