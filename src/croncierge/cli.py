"""Run a local callback server. Use HTTP for a lifetime independent of the caller."""

import argparse
import os
from contextlib import suppress
from pathlib import Path

from fastmcp.server.auth.providers.jwt import StaticTokenVerifier

from .server import create_server
from .webhooks import AllowedWebhooks, encrypted_store


def main() -> None:
    parser = argparse.ArgumentParser(prog="croncierge")
    parser.add_argument("--db", default="~/.croncierge/schedules.db")
    parser.add_argument(
        "--stdio", action="store_true", help="Run as a child of one MCP host"
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument(
        "--webhook-origin", action="append", help="Allow an exact HTTPS callback origin"
    )
    args = parser.parse_args()
    token = os.environ.get("CRONCIERGE_TOKEN")
    if args.stdio and (token or args.webhook_origin):
        parser.error("Use HTTP for bearer auth and webhook subscriptions.")
    if not token and (
        args.webhook_origin or args.host not in ("127.0.0.1", "localhost", "::1")
    ):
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
    if args.webhook_origin:
        key = os.environ.get("CRONCIERGE_WEBHOOK_KEY")
        if not key:
            parser.error(
                "Set CRONCIERGE_WEBHOOK_KEY to a persistent Fernet key for webhook leases."
            )
        path = Path(args.db).expanduser()
        directory = path.with_name(path.name + ".webhooks")
        hooks = AllowedWebhooks(
            args.webhook_origin, store=encrypted_store(directory, key)
        )
    server = create_server(args.db, auth=auth, webhooks=hooks)
    with suppress(KeyboardInterrupt):
        if args.stdio:
            server.run(transport="stdio", show_banner=False)
        else:
            server.run(
                transport="http", host=args.host, port=args.port, show_banner=False
            )


if __name__ == "__main__":
    main()
