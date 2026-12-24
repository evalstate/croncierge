# Croncierge

**Wake-up calls for agents.**

Croncierge is a small MCP server that calls your agent back. Ask for a call at nine, when another agent sends a message, or when the next version of FastMCP lands on PyPI.

## Run the server

Start Croncierge with [uv](https://docs.astral.sh/uv/getting-started/installation/).

```sh
uvx croncierge
```

Leave it running. Add `http://127.0.0.1:8765/mcp` as a Streamable HTTP server in your local agent’s MCP settings. Two agents can share the same server, and either can disconnect while the other keeps listening.

## Receive a callback

In a second terminal, open a push subscription.

```sh
uvx croncierge listen first-call --once
```

Wait for **Listening**, then ask your agent to create a clock.

> Use Croncierge to create a clock feed called `first-call` for 30 seconds from now. Show me the deadline, then finish this turn.

The listener prints the event and exits. Compare `data.payload.scheduled_for` to the deadline your agent received. Use a new feed name to try again.

## Connect an agent that can listen

Croncierge uses [FastMCP](https://gofastmcp.com/docs/servers/events) to send a single [MCP event](https://modelcontextprotocol.io/extensions/events/overview), `feed.event`. Each feed is a named source of events. An agent can subscribe to several at once and decide what to do when one arrives.

- **Schedule a callback.** Ask your agent to subscribe with `{"feeds":["mornings"]}` and create a clock called `mornings` for 08:30 on weekdays in New York.
- **Send a message.** Have a reviewer create an inbox named `reviews` and subscribe to it. A coding agent can call `publish` with a branch name and a summary. The reviewer can also read the [inbox](https://github.com/jlowin/croncierge/blob/main/docs/inboxes.mdx) later.
- **Follow a release.** Ask your agent to find FastMCP with `list_catalog`, start a feed if needed, and subscribe to major and minor releases. The first check records existing versions quietly. One check every five minutes serves all subscribers.

Immediate delivery needs a connected push listener or a host that renews a webhook subscription. Hosts with tools alone can call `list_events` to read history.

## Self-hosting

The default database is `~/.croncierge/schedules.db`. Ordinary feeds retain events for 24 hours by default. An inbox keeps them until deleted. **All clients share access to every feed.** [Protect your server](https://github.com/jlowin/croncierge/blob/main/docs/hosting.mdx#protect-access) and keep secrets out of payloads.

For a single desktop host, use `uvx croncierge --stdio` with its own `--db` path. The timer runs while the process is alive.

[GitHub](https://github.com/jlowin/croncierge) · [Quickstart](https://github.com/jlowin/croncierge/blob/main/docs/quickstart.mdx) · [Feed catalog](https://github.com/jlowin/croncierge/tree/main/feeds) · [Build a feed](https://github.com/jlowin/croncierge/blob/main/docs/feeds.mdx)
