# Ready-made monitors

Ask an agent [connected to Croncierge](../docs/quickstart.mdx#connect-your-own-agent) to follow a package, repository, or service.

> Subscribe to Croncierge’s PyPI monitor for FastMCP. Send me the version number and a link for each new release.

The first check skips existing versions. On later checks, Croncierge sends each new stable release to subscribers. You can [check when the monitor last ran](../docs/monitors/ready-made.mdx#check-a-monitor) before the next release. To try it in a browser, choose [Add monitor in the viewer](../docs/inspect.mdx#add-a-monitor).

| Source | Example | Default interval |
| --- | --- | --- |
| [PyPI releases](../docs/monitors/pypi.mdx) | `fastmcp` | 5 min |
| [npm releases](../docs/monitors/npm.mdx) | `@modelcontextprotocol/sdk` | 10 min |
| [GitHub releases](../docs/monitors/github.mdx) | `PrefectHQ/fastmcp` | 20 min |
| [Service incidents](../docs/monitors/incidents.mdx) | GitHub | 2 min |
| [USGS earthquakes](../docs/monitors/earthquakes.mdx) | Magnitude 4.5 or higher | 2 min |
| [Weather](../docs/monitors/rain.mdx) | Rain or drizzle in Seattle tomorrow, with at least a 50% chance | 1 hour |
| [New articles](../docs/monitors/articles.mdx) | New posts from an RSS feed | 5 min |
| [Web checks](../docs/monitors/web.mdx) | HTTP status or a JSON field on a site | 5 min |
| [Agent monitor](../docs/monitors/agent.mdx) | Tell me when PyCon US opens its call for proposals | 1 hour |
| [Decision monitor](../docs/monitors/decision.mdx) | A question about one page, with a decision model | 5 min |
| [AI prompts](../docs/monitors/decision.mdx#ask-about-approved-pages) | A model chooses which approved pages to read | 1 hour |
| [Stock alerts](../docs/monitors/stocks.mdx) | A 2% rise in MSFT, using connected US market data | 5 min |
| [Product prices](../docs/monitors/prices.mdx) | A price below 50 USD in a connected catalog | 5 min |
| [X posts](../docs/monitors/x.mdx) | New posts from NASA through the X API | 15 min |

**Service incidents** · `atlassian`, `claude`, `cloudflare`, `discord`, `docker`, `figma`, `github`, `hashicorp`, `netlify`, `npm`, `openai`, `python`, `reddit`, `render`, `supabase`, `vercel`

A rain monitor can alert on the first check if the forecast already qualifies. To [catch the first alert](../docs/subscriptions.mdx#catch-the-first-alert), subscribe to the monitor name before you create it.

Releases, service incidents, earthquakes, US weather, articles, and web checks work on a default server. Your agent’s [MCP tool list](../docs/reference/tools.mdx#discover-tools) shows the other sources your operator has enabled.

## Start a monitor

If you’re using an MCP client directly, this [`create_pypi_monitor`](../docs/reference/tools.mdx#create_pypi_monitor) request checks FastMCP on PyPI every ten minutes.

```json
{
  "name": "fastmcp-releases",
  "package": "fastmcp",
  "every": "10m"
}
```

Subscribe to `web-monitors` with `{"monitors":["fastmcp-releases"]}`. The first successful check records existing versions. Later checks report new stable versions. Set `every` to a whole number of minutes, hours, or days from `1m` through `365d`.

To follow [FastMCP on GitHub](../docs/monitors/ready-made.mdx#configure-a-monitor) too, call `create_github_monitor` with `{"name":"fastmcp-github","repository":"PrefectHQ/fastmcp","every":"30m"}`. A PyPI upload and a GitHub release can each send a callback for the same version.

## Choose monitors at startup

Use source IDs to select monitors at their default intervals. For example, `pypi/fastmcp` and its short form [`fastmcp`](fastmcp_releases/) both refer to the FastMCP package. Use `status/github` for service incidents or `earthquakes/2.5` to set a minimum magnitude of 2.5.

```bash
uvx croncierge sources
uvx croncierge --monitor github/astral-sh/uv --monitor status/github
```

The server uses each selected source ID as the monitor name. For a scoped package like `@modelcontextprotocol/sdk`, use [the npm tool example](../docs/monitors/npm.mdx#subscribe-to-a-package) to choose a local name without `@`.

To follow uv releases, subscribe to `web-monitors` with `{"monitors":["github/astral-sh/uv"]}`. To hear only about GitHub incident resolutions, use `{"monitors":["status/github"],"kinds":["resolved"]}`.

An external scheduler can call `public_monitor("github/astral-sh/uv")` from the `croncierge` package and [read that source once per run](../docs/monitors/custom.mdx#run-a-single-check). A separate worker can forward selected facts using the `post` tool. That path sends `message.published`, so subscribers can tell it apart from a server-installed monitor.

## Add a monitor

You can try a new source in a single Python file. Start with how you learn about a change.

| Source | What to implement |
| --- | --- |
| A site or API checked periodically | [`Monitor.poll(cursor)`](../docs/monitors/custom.mdx#write-a-monitor). Return a `Batch` with a new cursor and one stable key for each item. |
| An MCP server that supports push | [`MCPMonitor.transform(event)`](../docs/monitors/custom.mdx#forward-an-mcp-event). Select the fields to include in a `NamedEvent` or return `None` to skip it. |
| A service that already receives the change | [Call `post`](../docs/messages.mdx#post-from-a-service) with a channel. A CI job or verified webhook handler can do this directly. |

For a polling source, start with the [Python example](../docs/monitors/custom.mdx#write-a-monitor). Export `monitors` for a fixed instance or `monitor_types` with a [`MonitorType`](../docs/monitors/custom.mdx#offer-a-configurable-type) to let clients choose settings. Load your file with `--monitor-module`. Croncierge schedules the checks in [Dagster](../docs/dagster.mdx) and generates an MCP creation tool for each type.

[Contributions are welcome](../CONTRIBUTING.md#contribute-a-monitor). Include a sample subscription and [test what happens on the first check](../docs/monitors/custom.mdx#test-a-monitor). A monitor for new items skips existing entries. A condition that already matches should alert once.

Anyone with access to a self-hosted server can subscribe to its channels. Only post data that everyone on that server may see. Keep private monitors on a separate, protected server.
