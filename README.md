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
  <a href="#run-croncierge"><b>Run Croncierge</b></a> &nbsp; · &nbsp;
  <a href="#connect-your-agent">Connect your agent</a> &nbsp; · &nbsp;
  <a href="#mcp-events">MCP Events</a> &nbsp; · &nbsp;
  <a href="docs/welcome.mdx">Docs</a>
</p>

**Croncierge is a small MCP server that calls your agent back.** Ask for a call at nine, when another agent sends a message, or when the next version of FastMCP lands on PyPI.

Your agent can finish its turn. Croncierge keeps watch and sends an [MCP event](#mcp-events) to each subscribed host. The host decides whether to start a new turn. An inbox can keep the event for later.

## Run Croncierge

Start the server with [uv](https://docs.astral.sh/uv/getting-started/installation/).

```bash
git clone https://github.com/jlowin/croncierge.git
cd croncierge
uv run --locked croncierge
```

Leave it running at `http://127.0.0.1:8765/mcp`. One process and a local SQLite file are enough.

**See a callback without an AI model.** In a second terminal in the checkout, open the [live viewer](docs/inspect.mdx) against your server.

```bash
uv run --locked croncierge dev demo --url http://127.0.0.1:8765/mcp
```

Enter a note and choose **Wake me in 8s**. Watch the caller exit. A worker receives your note over MCP and calls a tool on a second server. Open **Details** to inspect the request, event and saved receipt.

## Connect your agent

Add `http://127.0.0.1:8765/mcp` as a Streamable HTTP server in your local agent’s MCP settings. See the [quickstart](docs/quickstart.mdx) for Claude Code, [stdio](docs/hosting.mdx#run-with-one-host) for desktop clients, or [webhooks](docs/webhooks.mdx) for cloud hosts.

A **feed** is a named source of events. Try these requests with a host that supports MCP Events.

### Schedule a callback

> Subscribe to Croncierge’s `feed.event` with `{"feeds":["first-call"]}`. Once you’re listening, create a clock feed named `first-call` for 30 seconds from now. Show me the deadline and finish this turn. When the event arrives, compare its timestamp with the deadline.

You can subscribe before a feed exists. Use a fresh name to repeat the exercise. [Clocks](docs/schedules.mdx) also support intervals, cron, time zones, pause, resume and snooze.

### Send a message between agents

Connect two agents to the same server. Ask the reviewer first.

> Create an inbox named `reviews` and subscribe to it. Show me each branch that’s ready for review.

Then ask the coding agent.

> Publish a summary of the current diff to `reviews`. Include the branch name in the message context.

The reviewer can [read the inbox later](docs/inboxes.mdx). A [CI job](docs/subscriptions.mdx#publish-from-a-service) can use the same `publish` tool.

### Follow a release

> Follow FastMCP on PyPI through Croncierge. When a major or minor version ships, send me the version and a link to the release.

The first check records existing versions quietly. One check every five minutes serves all subscribers. Ask your agent to search `list_catalog` for [other sources](feeds/), including GitHub releases and service incidents.

## MCP Events

A tool call returns a result to its caller. [MCP Events](https://modelcontextprotocol.io/extensions/events/overview) lets a server contact a subscriber later. Croncierge uses [FastMCP](https://gofastmcp.com/docs/servers/events) to expose one event, `feed.event`. Each feed supplies its own [typed payloads](docs/reference/event.mdx).

| What to receive | Subscription arguments |
| --- | --- |
| Messages on two feeds | `{"feeds":["reviews","builds"],"types":["message.published"]}` |
| Major and minor releases on `fastmcp` | `{"feeds":["fastmcp"],"kinds":["major","minor"]}` |
| Every event | `{"all":true}` |

A host needs an open push stream or a [renewed webhook](docs/webhooks.mdx) to react immediately. If yours only supports tools, it can read history with `list_events`. To [listen in a terminal](docs/subscriptions.mdx#listen-from-a-terminal), run `uv run --locked croncierge listen reviews`.

## Self-hosting

The server stores feeds in `~/.croncierge/schedules.db` and keeps 24 hours of history by default. An inbox keeps events until deleted. **All clients share access**, including to inboxes. [Protect your server](docs/hosting.mdx#protect-access) and keep secrets out of payloads.

[Write a feed in Python](docs/feeds.mdx#write-a-feed) or [forward another server’s MCP events](docs/feeds.mdx#forward-an-mcp-event). Agents use the same [MCP tools](docs/reference/tools.mdx) for both.

To read the full manual locally, run [`uv run --locked croncierge dev docs`](CONTRIBUTING.md#preview-the-docs) with Node.js 22.20 or later.

[Croncierge.ai](https://croncierge.ai) is a separate scheduling preview with its own [manual](https://croncierge.ai/manual). The feeds and inboxes described here run on the open-source server.

[Contributing](CONTRIBUTING.md) &nbsp; · &nbsp; [Security](SECURITY.md) &nbsp; · &nbsp; [Apache License 2.0](LICENSE)
