# FastMCP releases

Ask your agent to let you know when a new version of FastMCP appears on PyPI. The [watcher](../../src/croncierge/releases.py) records existing versions on its first check and checks again every five minutes. A new wheel and source archive for the same version count as one release. Previews and yanked files are excluded.

## Run it inside Croncierge

From the root of the checkout, start the server with the feed enabled.

```sh
uv run --locked croncierge --feed fastmcp
```

Connect your agent to `http://127.0.0.1:8765/mcp` and ask it to subscribe.

> Subscribe to `feed.event` with `{"feeds":["fastmcp"],"kinds":["minor","major"]}`. When a new version arrives, compare it to the FastMCP version in my lockfile and show me the release link.

Use `"kinds":["major"]` for major releases only. Omit `kinds` to include patches. The event’s `data.type` is `pypi.release`. Read the version, kind, project, publication time and URL from `data.payload`. See [FastMCP releases](../../docs/feeds.mdx#fastmcp-releases).
