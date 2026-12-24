<p align="center">
  <picture>
    <source media="(prefers-reduced-motion: no-preference) and (prefers-color-scheme: dark)" srcset="docs/images/bells-dark.webp">
    <source media="(prefers-reduced-motion: no-preference)" srcset="docs/images/bells.webp">
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/bells-still-dark.webp">
    <img src="docs/images/bells-still.webp" width="960" alt="">
  </picture>
  <br>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/wordmark-dark.png">
    <img src="docs/images/wordmark-light.png" width="340" alt="Croncierge">
  </picture>
</p>

<p align="center">
  <code>* * * * *</code><br>
  <strong>Wake-up calls for agents.</strong>
</p>

<p align="center">
  <a href="#getting-started"><b>Getting started</b></a> &nbsp; · &nbsp;
  <a href="#mcp-events">MCP Events</a> &nbsp; · &nbsp;
  <a href="feeds/">Feed catalog</a> &nbsp; · &nbsp;
  <a href="docs/welcome.mdx">Documentation</a>
</p>

**Croncierge is an open-source, MCP-native event broker for AI agents.** Agents can schedule their own wake-ups and respond to changes in external systems without spending tokens on repeated checks.

| Use case | What an agent can do |
| --- | --- |
| [Sleep](docs/schedules.mdx#one-time-alarms) | Pause a task for a fixed delay and receive a callback with the context needed to resume it. |
| [Schedule wake-ups](docs/schedules.mdx) | Set a one-time reminder or use intervals and cron for recurring work, such as a weekday briefing at 9 AM local time. |
| [Send messages between agents](docs/subscriptions.mdx#receive-a-message) | Delegate a long-running task to another agent and keep working until it sends back the result. |
| [Collect events in an inbox](docs/inboxes.mdx) | Gather alerts from several sources for a human or another agent to review in one place. |
| [Subscribe to external feeds](docs/catalog.mdx) | Start a compatibility check when a new version of a dependency appears on PyPI. |

Croncierge delivers callbacks, messages, and feed updates asynchronously through [MCP Events](https://modelcontextprotocol.io/extensions/events/overview).

## Getting started

Start the server from a checkout with [uv](https://docs.astral.sh/uv/getting-started/installation/).

```bash
git clone https://github.com/jlowin/croncierge.git
cd croncierge
uv run --locked croncierge
```

Connect an MCP client to `http://127.0.0.1:8765/mcp` over Streamable HTTP. The [quickstart](docs/quickstart.mdx) covers agent setup and includes a terminal walkthrough.

The [event viewer](docs/inspect.mdx) traces a callback across two MCP servers without an AI model or API key. Open it in a second terminal from the same checkout.

```bash
uv run --locked croncierge dev demo --url http://127.0.0.1:8765/mcp
```

## MCP Events

Croncierge is built with [FastMCP](https://gofastmcp.com/docs/servers/events). Agents use [MCP tools](docs/reference/tools.mdx) to create and manage **feeds**, each of which is a named source of events. A single [subscription](docs/subscriptions.mdx) to [`feed.event`](docs/reference/event.mdx) can combine scheduled callbacks, messages, and updates from several sources.

Automatic wake-ups require a host that supports MCP Events. Clients with tools alone can read the last 24 hours of events by default. An [inbox](docs/inboxes.mdx) keeps its entries until someone deletes them.

The [feed catalog](feeds/) includes GitHub releases, PyPI packages, and service status updates. The [Python API](docs/feeds.mdx) supports custom feeds that check an external source or forward events from another MCP server.

## Self-hosting

The [standalone server](docs/hosting.mdx) uses one SQLite database, stored at `~/.croncierge/schedules.db` by default. **All clients share access to every feed and inbox.** [Authentication](docs/hosting.mdx#protect-access) controls access to the server as a whole.

[Croncierge.ai](https://croncierge.ai) is a separate preview for hosted scheduling with its own [MCP interface](https://croncierge.ai/manual).

[Local documentation](CONTRIBUTING.md#preview-the-docs) &nbsp; · &nbsp; [Contributing](CONTRIBUTING.md) &nbsp; · &nbsp; [Security](SECURITY.md) &nbsp; · &nbsp; [Apache License 2.0](LICENSE)
