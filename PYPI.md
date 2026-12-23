# Croncierge

**Wake-up calls for agents.**

Croncierge is a [FastMCP](https://gofastmcp.com/docs/servers/events) server for scheduled callbacks, messages between agents, and feeds. Agents use MCP tools to create schedules and publish messages. Receiving hosts subscribe through [MCP Events](https://modelcontextprotocol.io/extensions/events/overview).

## Run the server

Start Croncierge with [uv](https://docs.astral.sh/uv/getting-started/installation/).

```sh
uvx croncierge
```

Leave the server running and connect your agent to `http://127.0.0.1:8765/mcp` over Streamable HTTP. All clients of this server share the schedules in `~/.croncierge/schedules.db`.

If your MCP client starts its own server over stdio, set the command to `uvx` and the arguments to `croncierge` and `--stdio`. The timer runs while that process is alive.

## Book a callback

Ask an agent that supports MCP Events to subscribe and schedule a check.

> Subscribe to `schedule.fired` on the `meetings` topic. Book a callback on that topic for every weekday at 8:30 AM New York time. When it arrives, check my calendar and flag any meetings that overlap.

The receiving agent needs calendar access. Croncierge keeps the schedule and sends the event. Leave a push listener open or use a host with a renewable webhook subscription.

## Send a message

Have a reviewer subscribe to `message.published` with `{"topic":"reviews"}`. An agent editing code can call `publish` on `reviews` with a summary and branch name as soon as the change is ready. All clients share the same server and can subscribe to any topic. Keep secrets out of payloads.

## Follow a release feed

Start the server with `uvx croncierge --feed fastmcp`. Croncierge records existing versions on PyPI, then checks every five minutes. Ask your agent to subscribe to `fastmcp.released` with `level="minor"` for new major and minor versions. Use `"all"` to include patch releases.

See [the project](https://github.com/jlowin/croncierge) for scheduling rules, authentication, and webhook setup. For managed hosting, see the [Croncierge.ai manual](https://croncierge.ai/manual).
