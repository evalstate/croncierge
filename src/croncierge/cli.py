"""Run a local event broker. Use HTTP for a lifetime independent of the caller."""

import argparse
import errno
import os
import shutil
import socket
import subprocess
import sys
from contextlib import suppress
from pathlib import Path

from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from fastmcp_events import WebhookDelivery

from . import _library, _listen
from ._builtin import default_plugins
from ._location import DagsterDeployment
from .catalog import public_monitor, public_sources, resolve_source
from .definitions import CODE_MONITORS, Producer
from .monitor_plugins import CodeMonitors, DecisionMonitors
from .postgres import PostgresStore
from .server import Croncierge
from .store import AlreadyRunning
from .webhooks import LEASE, AllowedWebhooks, encrypted_store

MINT = "mint@4.3.204"


def _dev(parser: argparse.ArgumentParser, target: str, flags: list[str]) -> None:
    """Use the developer checkout even when invoked from a subdirectory."""
    root = Path(__file__).resolve().parents[2]
    if not (root / "src/croncierge/cli.py").is_file():
        root = Path.cwd()
    if not (root / "src/croncierge/cli.py").is_file():
        parser.error(
            "Developer commands need a Croncierge checkout. Clone "
            "https://github.com/jlowin/croncierge and run uv run croncierge dev "
            f"{target} there."
        )
    env = None
    if target == "docs":
        env = {k: v for k, v in os.environ.items() if not k.startswith("CRONCIERGE_")}
        directory = root / "docs"
        if not (directory / "docs.json").is_file():
            parser.error(
                f"Missing Mintlify configuration at {directory / 'docs.json'}."
            )
        npx = shutil.which("npx")
        if not npx:
            parser.error("Install Node.js 22.20 or newer with npm to preview the docs.")
        command = [npx, "--yes", MINT, "dev", "--no-telemetry", *flags]
    else:
        directory = root
        if not (root / "demo.py").is_file():
            parser.error(f"Missing demo.py in {root}.")
        command = [sys.executable, str(root / "demo.py"), *flags]
        if os.name == "posix":
            # A subprocess.run wrapper kills its child shortly after Ctrl+C.
            # Give the demo ownership of the signal and time for MCP cleanup.
            os.chdir(directory)
            os.execv(sys.executable, command)
    try:
        result = subprocess.run(command, cwd=directory, env=env, check=False)
    except KeyboardInterrupt:
        return
    if result.returncode:
        raise SystemExit(result.returncode)


def _port_in_use(host: str, port: int) -> bool:
    try:
        family, kind, proto, _, address = socket.getaddrinfo(
            host, port, type=socket.SOCK_STREAM, flags=socket.AI_PASSIVE
        )[0]
        with socket.socket(family, kind, proto) as sock:
            if os.name == "posix":
                # Match uvicorn, which can reuse a port that just closed.
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(address)
    except OSError as error:
        # Leave any other problem with the address for the server to report.
        return error.errno == errno.EADDRINUSE
    return False


def _run(server: Croncierge, args: argparse.Namespace) -> None:
    if args.stdio:
        server.run(transport="stdio", show_banner=False)
        return
    if _port_in_use(args.host, args.port):
        # The usual cause is a server with this database, which says where it is.
        with server._broker.store.own_timer():
            sys.exit(
                f"Port {args.port} is already in use by another program, or by a "
                "Croncierge server with a different database.\n"
                f"Choose another port, for example --port {args.port % 65535 + 1}."
            )
    server.run(transport="http", host=args.host, port=args.port)


def main() -> None:
    plugins = default_plugins()
    parser = argparse.ArgumentParser(
        prog="croncierge",
        description="Run Croncierge at http://127.0.0.1:8765/mcp with messages, tasks, clocks, pings, decision monitors, and agent monitors.",
        epilog="Connect your agent to the running server. In a second terminal, 'croncierge listen' prints every event that the server sends.",
        allow_abbrev=False,
    )
    commands = parser.add_subparsers(
        dest="command", title="commands", metavar="[command]"
    )
    commands.add_parser("sources", help="Browse public sources to watch, offline")
    library = commands.add_parser(
        "plugins",
        help="List the plugins and monitors a server can have, and what each one needs",
        allow_abbrev=False,
    )
    for each in (library, parser):
        each.add_argument(
            "--plugin",
            action="append",
            default=[],
            metavar="FILE",
            help="Python file or module with plugins or monitors of your own. Repeat for more.",
        )
    listen = commands.add_parser(
        "listen",
        help="Print every event from a running server",
        description="Print the events of every plugin on a server, starting now. Redirect stdout for one JSON event per line.",
        allow_abbrev=False,
    )
    listen.add_argument(
        "--type",
        action="append",
        help="Only events of this type, e.g. clock.fired. Repeat to add more.",
    )
    listen.add_argument("--once", action="store_true", help="Exit after one event")
    listen.add_argument(
        "--url",
        default="http://127.0.0.1:8765/mcp",
        help="Trusted server URL (default: %(default)s). Sends CRONCIERGE_TOKEN when set.",
    )
    dev = commands.add_parser(
        "dev",
        help="Launch the developer documentation or interactive demo",
        description="Preview the Mintlify docs or launch the live MCP demo from a checkout.",
        epilog="Extra arguments go to the selected command. Use --no-open to print its URL.",
    )
    dev.add_argument(
        "target",
        choices=("docs", "demo"),
        help="docs opens Mintlify, demo opens the live viewer",
    )
    dev.add_argument("flags", nargs=argparse.REMAINDER, help=argparse.SUPPRESS)
    storage = parser.add_mutually_exclusive_group()
    storage.add_argument(
        "--db",
        default="~/.croncierge/schedules.db",
        help="SQLite broker database (default: %(default)s)",
    )
    storage.add_argument(
        "--postgres",
        action="store_true",
        help="Share storage with remote workers using CRONCIERGE_POSTGRES_DSN.",
    )
    parser.add_argument(
        "--stdio", action="store_true", help="Run as a child of one MCP host"
    )
    parser.add_argument(
        "--host", default="127.0.0.1", help="Bind address (default: %(default)s)"
    )
    parser.add_argument(
        "--port", type=int, default=8765, help="HTTP port (default: %(default)s)"
    )
    parser.add_argument(
        "--webhooks",
        action="store_true",
        help="Send events to any public HTTPS address that a signed-in client registers and that confirms it.",
    )
    parser.add_argument(
        "--webhook-origin",
        action="append",
        help="Only send webhooks to this exact HTTPS origin. Repeat to allow more.",
    )
    parser.add_argument(
        "--webhook-dir",
        help="Persistent directory for encrypted webhook leases. Required for webhooks with --postgres.",
    )
    # The old name of --plugin for a file with monitors.
    parser.add_argument(
        "--monitor-module", action="append", dest="plugin", help=argparse.SUPPRESS
    )
    parser.add_argument(
        "--monitor",
        action="append",
        default=[],
        metavar="ID",
        help="Start watching pypi/<package>, npm/<package>, github/<owner>/<repo>, or another ID from croncierge sources. Repeat for more.",
    )
    parser.add_argument(
        "--site",
        action="append",
        metavar="HTTPS_ORIGIN",
        help="Only let monitors read pages on this exact public HTTPS origin. Repeat to allow more. By default they can read any public page.",
    )
    parser.add_argument(
        "--enable",
        action="append",
        default=[],
        choices=sorted(CODE_MONITORS),
        metavar="NAME",
        help="Let agents create a type of code monitor: %(choices)s. Repeat for more.",
    )
    parser.add_argument(
        "--disable",
        action="append",
        default=[],
        choices=sorted({*plugins, "agent-monitors", "decision-monitors"}),
        metavar="PLUGIN",
        help="Turn off a plugin, with its tools and events: %(choices)s. Its saved data stays. Repeat for more.",
    )
    parser.add_argument(
        "--scheduler",
        choices=("embedded", "dagster"),
        default="embedded",
        help="Run periodic checks in embedded Dagster (default) or a dedicated code location.",
    )
    parser.add_argument(
        "--dagster-url",
        help="Full GraphQL URL. Use CRONCIERGE_DAGSTER_TOKEN for authentication.",
    )
    parser.add_argument(
        "--dagster-location",
        help="Name of the dedicated Dagster code location.",
    )
    args = parser.parse_args()
    if args.command == "listen":
        _listen.run(listen, args)
        return
    if args.command == "sources":
        print(
            "Use pypi/<package>, npm/<package>, or github/<owner>/<repo> for public releases."
        )
        print("Examples and fixed sources (default intervals):")
        for info in public_sources():
            print(f"{info.id:<37} {info.every_seconds / 60:>2g}m  {info.description}")
        return
    if args.command == "plugins":
        try:
            _library.show(sorted(plugins), args.plugin)
        except ValueError as exc:
            library.error(str(exc))
        return
    if args.command == "dev":
        _dev(dev, args.target, args.flags)
        return
    scheduler = args.scheduler
    if scheduler == "embedded":
        if args.dagster_url or args.dagster_location or args.postgres:
            parser.error("For an external deployment, set --scheduler dagster.")
    else:
        if not (args.dagster_url and args.dagster_location):
            parser.error(
                "Set --dagster-url and --dagster-location for an external deployment."
            )
        try:
            scheduler = DagsterDeployment(
                args.dagster_url,
                args.dagster_location,
                token=os.getenv("CRONCIERGE_DAGSTER_TOKEN"),
            )
        except ValueError as exc:
            parser.error(str(exc))
    dsn = os.getenv("CRONCIERGE_POSTGRES_DSN") if args.postgres else None
    if args.postgres and not dsn:
        parser.error("--postgres requires CRONCIERGE_POSTGRES_DSN.")
    token = os.environ.get("CRONCIERGE_TOKEN")
    webhooks = args.webhooks or args.webhook_origin
    if args.stdio and (token or webhooks):
        parser.error("Use HTTP for bearer auth and webhook subscriptions.")
    if not token and (webhooks or args.host not in ("127.0.0.1", "localhost", "::1")):
        parser.error(
            "Set CRONCIERGE_TOKEN before enabling webhooks or an external bind."
        )
    auth = (
        StaticTokenVerifier(
            tokens={
                token: {
                    "client_id": "owner",
                    "scopes": ["schedule"],
                    "sub": "owner",
                }
            }
        )
        if token
        else None
    )
    hooks = None
    if webhooks:
        key = os.environ.get("CRONCIERGE_WEBHOOK_KEY")
        if not key:
            parser.error(
                "Set CRONCIERGE_WEBHOOK_KEY to a persistent Fernet key for webhook leases."
            )
        path = Path(args.db).expanduser()
        if args.postgres and not args.webhook_dir:
            parser.error(
                "Set --webhook-dir for this PostgreSQL broker's encrypted leases."
            )
        directory = (
            Path(args.webhook_dir).expanduser()
            if args.webhook_dir
            else path.with_name(path.name + ".webhooks")
        )
        leases = encrypted_store(directory, key)
        hooks = (
            AllowedWebhooks(args.webhook_origin, store=leases)
            if args.webhook_origin
            else WebhookDelivery(store=leases, max_ttl=LEASE)
        )
    try:
        monitors: list[Producer] = [public_monitor(name) for name in args.monitor]
        if len({resolve_source(each.name).id for each in monitors}) != len(monitors):
            parser.error("Pass each --monitor ID only once.")
    except ValueError as exc:
        parser.error(f"argument --monitor: invalid choice. {exc}")
    for name in args.disable:
        plugins.pop(name, None)
    if args.site and "decision-monitors" in plugins:
        plugins["decision-monitors"] = lambda: DecisionMonitors(sites=args.site)
    try:
        loaded = [_library.load(source) for source in args.plugin]
    except ValueError as exc:
        parser.error(str(exc))
    own = [plugin for each in loaded for plugin in each.plugins]
    monitors += [monitor for each in loaded for monitor in each.monitors]
    types = [*dict.fromkeys(args.enable), *(t for each in loaded for t in each.types)]
    if monitors or types:
        plugins["code-monitors"] = lambda: CodeMonitors(
            monitors, types=types, sites=args.site
        )
    if args.site and not {"code-monitors", "decision-monitors"} & plugins.keys():
        parser.error("--site needs decision monitors or code monitors.")
    try:
        if len({each.name for each in own}) < len(own):
            raise ValueError("Two of your plugins have the same name.")
        # One with the name of a built-in plugin takes its place.
        taken = {each.name for each in own}
        builds = [build for name, build in sorted(plugins.items()) if name not in taken]
        server = Croncierge(
            None if dsn else args.db,
            store=PostgresStore(dsn) if dsn else None,
            auth=auth,
            webhooks=hooks,
            plugins=[*(build() for build in builds), *own],
            scheduler=scheduler,
        )
    except ImportError:
        parser.error(
            "Install the monitor module and its dependencies before starting Croncierge."
        )
    except AlreadyRunning as exc:
        sys.exit(str(exc))
    except (ValueError, RuntimeError) as exc:
        parser.error(str(exc))
    try:
        with suppress(KeyboardInterrupt):
            _run(server, args)
    except AlreadyRunning as exc:
        sys.exit(str(exc))


if __name__ == "__main__":
    main()
