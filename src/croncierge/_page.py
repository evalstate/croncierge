"""Serve the message board as a web page, drawn from the tools that agents call."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import TYPE_CHECKING

from fastmcp.exceptions import NotFoundError, ToolError, ValidationError
from starlette.requests import Request
from starlette.responses import (
    FileResponse,
    HTMLResponse,
    JSONResponse,
    PlainTextResponse,
    Response,
    StreamingResponse,
)
from starlette.types import Receive, Scope, Send

from .events import FEED_EVENT

if TYPE_CHECKING:
    from .server import Croncierge

PATH = "/board"
FILES = Path(__file__).parent / "page"
ASSETS = {"board.css", "board.js", "favicon.svg"}
LOOPBACK = {"127.0.0.1", "localhost", "::1"}
# Also catches what no event announces, such as a deleted or expired message.
REFRESH_SECONDS = 30.0
HEADERS = {
    "Content-Security-Policy": "default-src 'self'; frame-ancestors 'none'; "
    "base-uri 'none'; form-action 'none'",
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
}


class Updates(StreamingResponse):
    """An open page must not turn a normal shutdown into a traceback."""

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        except asyncio.CancelledError:
            await send({"type": "http.response.body", "body": b"", "more_body": False})


def install(server: Croncierge) -> None:
    """Add the page's read-only routes. Without its tool, the page is not found."""

    async def refusal(request: Request, tool: str = "read_board") -> Response | None:
        # Custom routes skip the MCP endpoint's token check. A parent server's
        # authentication shows up in the scope.
        if server.auth is not None or "auth" in request.scope:
            return PlainTextResponse(
                "The message board page is only for servers without authentication. "
                "Ask an agent to call read_board instead.",
                status_code=403,
            )
        # Another website can point its own hostname at this machine.
        if (request.url.hostname or "") not in LOOPBACK:
            return PlainTextResponse(
                "Open this page through localhost.", status_code=403
            )
        if await server.get_tool(tool) is None:
            return PlainTextResponse("Not found", status_code=404)
        return None

    async def result(request: Request, tool: str, **arguments: str) -> Response:
        if refused := await refusal(request, tool):
            return refused
        try:
            found = await server.call_tool(tool, {**request.query_params, **arguments})
        except NotFoundError:
            return PlainTextResponse("Not found", status_code=404)
        except (ToolError, ValidationError) as exc:
            return PlainTextResponse(str(exc), status_code=400)
        return JSONResponse(found.structured_content, headers=HEADERS)

    @server.custom_route(PATH, methods=["GET"], include_in_schema=False)
    async def page(request: Request) -> Response:
        return await refusal(request) or HTMLResponse(
            (FILES / "board.html").read_text(encoding="utf-8"), headers=HEADERS
        )

    @server.custom_route(
        PATH + "/static/{name}", methods=["GET"], include_in_schema=False
    )
    async def asset(request: Request) -> Response:
        name = request.path_params["name"]
        if name not in ASSETS:
            return PlainTextResponse("Not found", status_code=404)
        return await refusal(request) or FileResponse(
            FILES / name, headers={"Cache-Control": "no-cache"}
        )

    @server.custom_route(PATH + "/threads", methods=["GET"], include_in_schema=False)
    async def threads(request: Request) -> Response:
        return await result(request, "read_board")

    @server.custom_route(
        PATH + "/channels/{channel:path}", methods=["GET"], include_in_schema=False
    )
    async def channel(request: Request) -> Response:
        name = request.path_params["channel"]
        return await result(request, "read_channel", channel=name)

    @server.custom_route(
        PATH + "/threads/{thread:path}", methods=["GET"], include_in_schema=False
    )
    async def thread(request: Request) -> Response:
        return await result(
            request, "read_thread", message_id=request.path_params["thread"]
        )

    @server.custom_route(PATH + "/updates", methods=["GET"], include_in_schema=False)
    async def updates(request: Request) -> Response:
        """Say when to read the board again. The page decides what to read."""
        log = server._broker.log

        async def stream() -> AsyncGenerator[str, None]:
            while True:
                # Take the position first so a write during the page's read counts.
                cursor = await log.head(FEED_EVENT)
                yield "data: changed\n\n"
                await log.wait(FEED_EVENT, cursor, REFRESH_SECONDS)

        return await refusal(request) or Updates(
            stream(), media_type="text/event-stream", headers=HEADERS
        )
