# Code monitors

These are the [web monitors](https://docs.croncierge.ai/web-monitors) that come with Croncierge and use ordinary Python. An agent [connected to a server](https://docs.croncierge.ai/quickstart) can create any that are turned on from a prompt.

> Subscribe to Croncierge’s PyPI monitor for FastMCP. Send me the version number and a link for each new release.

| Source | Example | Default interval |
| --- | --- | --- |
| [PyPI releases](https://docs.croncierge.ai/monitors/pypi) | `fastmcp` | 5 min |
| [npm releases](https://docs.croncierge.ai/monitors/npm) | `@modelcontextprotocol/sdk` | 10 min |
| [GitHub releases](https://docs.croncierge.ai/monitors/github) | `PrefectHQ/fastmcp` | 20 min |
| [Service incidents](https://docs.croncierge.ai/monitors/statuspage) | GitHub | 2 min |
| [Earthquakes](https://docs.croncierge.ai/monitors/earthquake) | Magnitude 4.5 or higher | 2 min |
| [Weather](https://docs.croncierge.ai/monitors/weather) | A 50% chance of rain in Seattle tomorrow | 1 hour |
| [New articles](https://docs.croncierge.ai/monitors/articles) | Posts in an RSS feed | 5 min |
| [Web checks](https://docs.croncierge.ai/monitors/web) | An HTTP status or a JSON field | 5 min |
| [Stock alerts](https://docs.croncierge.ai/monitors/stock) | A 2% rise in MSFT | 5 min |
| [X posts](https://docs.croncierge.ai/monitors/x) | New posts from NASA | 15 min |

**Service incidents** · `atlassian`, `claude`, `cloudflare`, `discord`, `docker`, `figma`, `github`, `hashicorp`, `netlify`, `npm`, `openai`, `python`, `reddit`, `render`, `supabase`, `vercel`

Stock alerts and X posts need an account with a key. `uvx croncierge --enable pypi` turns one of the others on, and `uvx croncierge plugins` lists the names.

Two more kinds of web monitor use an AI model. A [decision monitor](https://docs.croncierge.ai/monitors/decision) answers a yes-or-no question about one page, and an [agent monitor](https://docs.croncierge.ai/monitors/agent) searches the web.

## Monitors at startup

A server can start with monitors in place. `uvx croncierge sources` lists the names to use.

```bash
uvx croncierge --monitor github/astral-sh/uv --monitor statuspage/github
```

The name is also what agents subscribe to, so `{"monitors":["github/astral-sh/uv"]}` follows uv releases. `{"monitors":["statuspage/github"],"kinds":["resolved"]}` only reports GitHub incidents that are over.

## Writing a monitor

A new source takes one Python file, and [Code monitor](https://docs.croncierge.ai/monitors/code#writing-a-code-monitor) in the docs has a complete example. The starting point depends on where the news comes from.

| Source | Starting point |
| --- | --- |
| A site, file, or API that has to be checked | [`Monitor`](https://docs.croncierge.ai/monitors/code#writing-a-code-monitor) |
| Events from another MCP server | [`MCPMonitor`](https://docs.croncierge.ai/monitors/code#events-from-another-mcp-server) |
| A script or service that already knows about the change | [A message in a channel](https://docs.croncierge.ai/messages#posting-from-a-script) |

[CONTRIBUTING](../CONTRIBUTING.md#contribute-a-monitor) explains how to add a monitor to this repository.
