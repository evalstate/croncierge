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

Ask an agent that supports MCP Events to subscribe.

> Subscribe to Croncierge’s `schedule.fired` event on the `releases` topic. When a callback arrives, look up the package in its context on PyPI. Send me the latest version and a link to the release.

Once it confirms the subscription, book the callback.

> Book a callback in one minute on the `releases` topic. Save `fastmcp` as the package in the context and leave the note “Check the FastMCP release on PyPI.” Show me the schedule ID.

You get a schedule ID now. In a minute, compare the agent’s answer with [FastMCP on PyPI](https://pypi.org/project/fastmcp/). If the agent has no web access, ask it to show the note and match the event’s schedule ID to the receipt. The receiving agent chooses what to do with the callback. Keep secrets out of notes and context.

See [the project](https://github.com/jlowin/croncierge) for scheduling rules, authentication, and webhook setup. For managed hosting, see the [Croncierge.ai manual](https://croncierge.ai/manual).
