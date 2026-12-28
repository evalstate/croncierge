# Code monitors

These are the [web monitors](../docs/web-monitors.mdx) that come with Croncierge and use ordinary Python. An agent [connected to a server](../docs/quickstart.mdx) can create any that are turned on from a prompt.

> Subscribe to Croncierge’s PyPI monitor for FastMCP. Send me the version number and a link for each new release.

| Source | Example | Default interval |
| --- | --- | --- |
| [PyPI releases](../docs/monitors/pypi.mdx) | `fastmcp` | 5 min |
| [npm releases](../docs/monitors/npm.mdx) | `@modelcontextprotocol/sdk` | 10 min |
| [GitHub releases](../docs/monitors/github.mdx) | `PrefectHQ/fastmcp` | 20 min |
| [Service incidents](../docs/monitors/incidents.mdx) | GitHub | 2 min |
| [Earthquakes](../docs/monitors/earthquakes.mdx) | Magnitude 4.5 or higher | 2 min |
| [Weather](../docs/monitors/rain.mdx) | A 50% chance of rain in Seattle tomorrow | 1 hour |
| [New articles](../docs/monitors/articles.mdx) | Posts in an RSS feed | 5 min |
| [Web checks](../docs/monitors/web.mdx) | An HTTP status or a JSON field | 5 min |
| [Stock alerts](../docs/monitors/stocks.mdx) | A 2% rise in MSFT | 5 min |
| [Product prices](../docs/monitors/prices.mdx) | A price below 50 USD | 5 min |
| [X posts](../docs/monitors/x.mdx) | New posts from NASA | 15 min |

**Service incidents** · `atlassian`, `claude`, `cloudflare`, `discord`, `docker`, `figma`, `github`, `hashicorp`, `netlify`, `npm`, `openai`, `python`, `reddit`, `render`, `supabase`, `vercel`

Stock alerts and X posts need an account, and product prices need a data source that’s connected to the server. `uvx croncierge --enable pypi` turns one of the others on, and `uvx croncierge --help` lists the names.

Two more kinds of web monitor use an AI model. A [decision monitor](../docs/monitors/decision.mdx) answers a yes-or-no question about one page, and an [agent monitor](../docs/monitors/agent.mdx) searches the web.

## Monitors at startup

A server can start with monitors in place. `uvx croncierge sources` lists the names to use.

```bash
uvx croncierge --monitor github/astral-sh/uv --monitor status/github
```

The name is also what agents subscribe to, so `{"monitors":["github/astral-sh/uv"]}` follows uv releases. `{"monitors":["status/github"],"kinds":["resolved"]}` only reports GitHub incidents that are over.

## Writing a monitor

A new source takes one Python file, and [Code monitor](../docs/monitors/code.mdx#writing-a-code-monitor) in the docs has a complete example. The starting point depends on where the news comes from.

| Source | Starting point |
| --- | --- |
| A site, file or API that has to be checked | [`Monitor`](../docs/monitors/code.mdx#writing-a-code-monitor) |
| Events from another MCP server | [`MCPMonitor`](../docs/monitors/code.mdx#events-from-another-mcp-server) |
| A script or service that already knows about the change | [A message in a channel](../docs/messages.mdx#posting-from-a-script) |

[CONTRIBUTING](../CONTRIBUTING.md#contribute-a-monitor) explains how to add a monitor to this repository.
