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
  <a href="#connect-your-agent"><b>Connect your agent</b></a> &nbsp; · &nbsp;
  <a href="#mcp-events">MCP Events</a> &nbsp; · &nbsp;
  <a href="docs/inspect.mdx">Inspect a callback</a> &nbsp; · &nbsp;
  <a href="docs/welcome.mdx">Docs</a>
</p>

**Croncierge is an MCP-native event broker built with [FastMCP](https://gofastmcp.com/docs/servers/events).** Agents can schedule callbacks, exchange messages and follow releases. Each source is a feed. Subscribe to it over MCP or keep its events in an inbox for later.

## Connect your agent

An MCP client can book a call using tools. To receive one, it also needs to support [MCP Events](#mcp-events). If yours doesn’t yet, [inspect a callback with the event viewer](docs/inspect.mdx).

**Run locally** from the repository with [uv](https://docs.astral.sh/uv/getting-started/installation/).

```bash
git clone https://github.com/jlowin/croncierge.git
cd croncierge
uv run --locked croncierge
```

Leave Croncierge running and add `http://127.0.0.1:8765/mcp` as a Streamable HTTP server in your local agent’s MCP settings. If your host launches its own server, [configure it to run `uv run --locked croncierge --stdio`](docs/hosting.mdx#run-with-one-host).

<details>
<summary>Connect with Claude Code</summary>

In a second terminal, register the server and start a local session with the [MCP Events beta](https://code.claude.com/docs/en/mcp#subscribe-to-events-from-an-mcp-server) enabled. You’ll need Claude Code 2.1.345 or later and an eligible account and model.

```bash
claude mcp add --transport http croncierge http://127.0.0.1:8765/mcp
CLAUDE_CODE_EXPERIMENTAL_MCP_EVENTS=1 CLAUDE_CODE_EXPERIMENTAL_CODE_MODE=0 claude
```

Approve the subscription when prompted. Keep the terminal open. Quitting Claude Code or running `/clear` ends the subscription.

</details>

### Try a callback

Ask your agent to listen, then set a clock.

> Subscribe to Croncierge’s `feed.event` with `{"feeds":["meeting-prep"]}`. When the clock fires, check my calendar for a free half hour before the design review.

> Create a clock feed named `meeting-prep` for one minute from now. Show me the deadline.

The caller can exit as soon as it gets the receipt. The receiving host needs to stay available and have calendar access. The two can be different agents.

For recurring callbacks, try “every ten minutes for the next hour” or “every weekday at nine in New York.” Your agent can [preview times](docs/schedules.mdx) and [pause, resume, snooze or delete](docs/reference/tools.mdx) a clock.

### Send a message between agents

Connect two agents to the same HTTP server. Ask the reviewer first.

> Create a feed named `reviews` with `inbox: true`. Subscribe to `feed.event` with `{"feeds":["reviews"]}` and show me each branch that’s ready for review.

Then ask the coding agent in your repository.

> Publish a summary of the current diff to `reviews`. Include the branch name in the context.

The reviewer can act immediately or read the inbox later with `list_events`. A [CI job](docs/subscriptions.mdx#publish-from-a-service) can use the same `publish` tool.

### Follow a release

> Start a catalog feed named `fastmcp` using the `fastmcp` source. Subscribe to `feed.event` with `{"feeds":["fastmcp"],"kinds":["major","minor"]}`. When a new version ships, compare the release notes with the version pinned in this project.

The first check records what’s already on PyPI. Each new release triggers an event. One check every five minutes serves all subscribers.

Run `uv run --locked croncierge feeds` to browse the [built-in catalog](feeds/). You can also [write a feed](docs/feeds.mdx#write-a-feed) or [forward events from another MCP server](docs/feeds.mdx#forward-an-mcp-event).

## MCP Events

A tool call returns a result to the caller. [MCP Events](https://modelcontextprotocol.io/extensions/events/overview) lets a server send an event to a subscribed host later, even after the original caller has gone away.

Croncierge advertises one event, `feed.event`. Each [feed](docs/feeds.mdx) supplies its own named events and typed payloads. You can follow several of them in a single subscription.

| To receive | Subscription arguments |
| --- | --- |
| Clock firings | `{"types":["clock.fired"]}` |
| Messages on two feeds | `{"feeds":["engineering","reviews"],"types":["message.published"]}` |
| GitHub incidents marked resolved | `{"feeds":["status/github"],"kinds":["resolved"]}` |
| Everything | `{"all":true}` |

Use `get_feed` to discover a feed’s [payload schemas](docs/reference/event.mdx). Use [push](docs/subscriptions.mdx) for an open stream, a [webhook](docs/webhooks.mdx) for an HTTPS receiver with a renewable lease, or poll with a cursor. A host with tools alone can read history, but it cannot wake itself.

### See it happen

```bash
uv run --locked croncierge dev demo
```

[The live viewer](docs/inspect.mdx) starts two MCP servers and a worker. Book a call, watch the caller exit and inspect the event the worker uses to invoke a tool on the second server. No model or API key is required.

## Self-hosting

One process stores feeds, checkpoints and events in `~/.croncierge/schedules.db`. History defaults to 24 hours. An inbox keeps entries until you delete them. Everyone with access shares the same feeds. [Protect your server](docs/hosting.mdx#protect-access) and keep credentials out of event data.

[Croncierge.ai](https://croncierge.ai) hosts scheduled callbacks by invitation. The preview uses a separate [scheduling interface](https://croncierge.ai/manual). Run the open-source server for feeds and inboxes.

[Contributing](CONTRIBUTING.md) &nbsp; · &nbsp; [Security](SECURITY.md) &nbsp; · &nbsp; [Apache License 2.0](LICENSE)
