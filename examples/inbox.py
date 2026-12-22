"""Independent MCP server with one tool that writes to a local review inbox."""

import json
import os
import sys
from pathlib import Path
from uuid import uuid4

from fastmcp import FastMCP
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier


def create_inbox(directory: Path, token: str) -> FastMCP:
    auth = StaticTokenVerifier(tokens={token: {"client_id": "worker", "sub": "worker"}})
    server = FastMCP("Review inbox", auth=auth)

    @server.tool()
    def record_callback(event: dict) -> str:
        """Save an MCP event and return its receipt filename."""
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        path = directory / f"{uuid4().hex}.json"
        with path.open("x", encoding="utf-8") as file:
            json.dump(event, file, ensure_ascii=False, indent=2)
            file.write("\n")
        return path.name

    return server


if __name__ == "__main__":
    server = create_inbox(Path(sys.argv[1]), os.environ["INBOX_TOKEN"])
    server.run(
        transport="http", host="127.0.0.1", port=int(sys.argv[2]), show_banner=False
    )
