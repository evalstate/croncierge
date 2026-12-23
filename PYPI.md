# Croncierge

**Wake-up calls for agents.**

Croncierge is a [FastMCP](https://gofastmcp.com/docs/servers/events) server for one-time and recurring callbacks. Agents use MCP tools to manage schedules and [MCP Events](https://modelcontextprotocol.io/extensions/events/overview) to receive them.

## Run the server

Start Croncierge with [uv](https://docs.astral.sh/uv/getting-started/installation/).

```sh
uvx croncierge
```

Leave the server running and connect your agent to `http://127.0.0.1:8765/mcp` over Streamable HTTP. All clients of this server share the schedules in `~/.croncierge/schedules.db`.

If your MCP client starts its own server over stdio, set the command to `uvx` and the arguments to `croncierge` and `--stdio`. The timer runs while that process is alive.

## Receive a callback

Ask an agent that supports MCP Events to subscribe to `schedule.fired` on the `releases` topic. Once it confirms the subscription, ask it to book a call.

> Use Croncierge to remind me in one minute to review build 284. Put the callback on the `releases` topic.

The agent gets a receipt immediately. A minute later, Croncierge sends the note and context to matching subscribers. The receiving agent decides which tools to use. Keep secrets out of notes and context.

See [the project](https://github.com/jlowin/croncierge) for scheduling rules, authentication, and webhook setup. For managed hosting, see [Croncierge.ai](https://croncierge.ai).
