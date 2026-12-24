# Croncierge

**Wake-up calls for agents.**

Croncierge is an MCP-native event broker built with [FastMCP](https://gofastmcp.com/docs/servers/events). Agents and services use MCP tools to schedule callbacks and publish messages. Receiving hosts subscribe to callbacks, messages, and feeds through [MCP Events](https://modelcontextprotocol.io/extensions/events/overview).

## Run the server

Start Croncierge with [uv](https://docs.astral.sh/uv/getting-started/installation/).

```sh
uvx croncierge
```

Leave the server running and connect your agent to `http://127.0.0.1:8765/mcp` over Streamable HTTP. All clients of this server share the feeds and events in `~/.croncierge/schedules.db`.

If your MCP client starts its own server over stdio, set the command to `uvx` and the arguments to `croncierge` and `--stdio`. The timer runs while that process is alive.

## Book a callback

Ask an agent that supports MCP Events to subscribe and schedule a check.

> Subscribe to `feed.event` with `{"feeds":["meetings"]}`. Create a clock feed named `meetings` for every weekday at 08:30 in New York. When it fires, check my calendar for meetings that overlap.

The receiving agent needs calendar access. Leave a push listener open or use a host with a renewable webhook subscription.

## Send a message

Have a reviewer create a feed named `reviews` with `inbox: true` and subscribe to `feed.event` with `{"feeds":["reviews"]}`. A coding agent can call `publish` on `reviews` with a summary and branch name. Messages stay in the inbox until deleted. All clients share the same server and can read every inbox. Keep secrets out of payloads.

## Follow a feed

Use `uvx croncierge feeds` to browse the [catalog](https://github.com/jlowin/croncierge/tree/main/feeds). Choose sources with the `create_feed` tool or enable them at startup.

```sh
uvx croncierge --feed fastmcp --feed github/astral-sh/uv --feed status/github
```

Call `list_feeds` to see what’s running and `get_feed` for the subscription and payload schemas. To follow uv releases, subscribe to `feed.event` with `{"feeds":["github/astral-sh/uv"]}`. For major and minor FastMCP versions, use `{"feeds":["fastmcp"],"kinds":["major","minor"]}`.

The first successful check records the existing items. Subsequent checks send new items to subscribers.

To connect a new source, implement [`Feed` or `MCPFeed`](https://github.com/jlowin/croncierge/blob/main/docs/feeds.mdx). See [the project](https://github.com/jlowin/croncierge) for scheduling rules, authentication, and webhook setup. For managed scheduling, see the [Croncierge.ai manual](https://croncierge.ai/manual).
