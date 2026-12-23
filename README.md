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
  <a href="#live-demo">Live demo</a> &nbsp; · &nbsp;
  <a href="docs/welcome.mdx">Docs</a>
</p>

**Croncierge is a [FastMCP](https://gofastmcp.com/docs/servers/events) server for one-time and recurring callbacks.** Ask your agent to check on a deployment in fifteen minutes. It can save the build number with the schedule and end its turn. When it’s time to check, Croncierge sends the build number back in an [MCP event](#mcp-events).

## Connect your agent

An MCP client can book a call using tools. To receive one, it also needs to support [MCP Events](#mcp-events). If yours doesn’t yet, try the [live demo](#live-demo).

**Run locally** with [uv](https://docs.astral.sh/uv/getting-started/installation/).

```bash
git clone https://github.com/jlowin/croncierge.git
cd croncierge
uv run --locked croncierge
```

Leave Croncierge running and add `http://127.0.0.1:8765/mcp` as a Streamable HTTP server in your local agent’s MCP settings.

<details>
<summary>Connect with Claude Code</summary>

In a second terminal, register the server and start a local session with the [MCP Events beta](https://code.claude.com/docs/en/mcp#subscribe-to-events-from-an-mcp-server) enabled. You’ll need Claude Code 2.1.345 or later and an eligible account and model.

```bash
claude mcp add --transport http croncierge http://127.0.0.1:8765/mcp
CLAUDE_CODE_EXPERIMENTAL_MCP_EVENTS=1 CLAUDE_CODE_EXPERIMENTAL_CODE_MODE=0 claude
```

Approve the subscription when prompted. Keep the terminal open. Quitting Claude Code or running `/clear` ends the subscription.

</details>

**[Croncierge.ai](https://croncierge.ai)** runs the server for you. It’s in private preview. If you have an invitation, connect to `https://croncierge.ai/mcp` with OAuth. In [ChatGPT](https://developers.openai.com/plugins/build/mcp-events), add it as a custom MCP plugin in a workspace that supports Events.

### Try a callback

Ask your agent to listen for callbacks.

> Subscribe to Croncierge’s `schedule.fired` event on the `releases` topic. When a callback arrives, show me its note and schedule ID.

Once it confirms the subscription, book a call.

> Schedule a callback with Croncierge in one minute on the `releases` topic. Leave the note “Review build 284” and show me the schedule ID.

Your agent should return the schedule ID right away. A minute later, it should show **Review build 284** with the same ID.

For a recurring callback, try “every ten minutes for the next hour” or “every weekday at nine in New York.” Your agent can [preview upcoming times](docs/schedules.mdx) and [list, pause, resume, snooze, or cancel](docs/reference/tools.mdx) schedules.

## MCP Events

The [`create_schedule`](docs/reference/tools.mdx#create_schedule) tool call ends when Croncierge returns the receipt. The [MCP Events extension](https://modelcontextprotocol.io/extensions/events/overview) lets a client subscribe to messages the server sends later. Croncierge publishes just one event type, [`schedule.fired`](docs/reference/event.mdx), with the scheduled time, note, and context.

**The caller and subscriber can be different agents.** Try sending the second prompt from another agent on the same server. On Croncierge.ai, sign both into the same account. Once you have the receipt, you can close the second agent. The first is still listening on `releases`.

A client can [subscribe](docs/subscriptions.mdx) to one schedule, a topic, or every schedule it can access. Creating a schedule doesn’t subscribe anyone, so a callback can go unheard.

| Delivery | How the client receives the event |
| --- | --- |
| Push | Keeps an MCP stream open. The demo uses this method. |
| [Webhook](docs/webhooks.mdx) | Registers a verified HTTPS receiver and renews its lease. The original session can close. |
| Poll | Requests events since its last cursor. |

## Live demo

From the checkout, start the [interactive demo](docs/quickstart.mdx). It opens in your browser and runs entirely on your machine, without API keys.

```bash
uv run --locked croncierge dev demo
```

Choose **Wake me in 8s** and open **Details**. Watch the caller exit, then match the schedule ID in its receipt to the event a second client receives. That client calls `record_callback` on another MCP server. Use **Copy receipt path** to find the JSON file it wrote.

[![The live demo shows the caller exiting and the worker saving the callback for build 284.](docs/images/live-callback.png)](docs/quickstart.mdx)

To follow the event through the code, start with [the server](src/croncierge/server.py), where Croncierge registers and emits `schedule.fired`. The [minimal listener](examples/listen.py) prints each event. The [demo worker](examples/worker.py) checks it against the receipt before calling the [inbox](examples/inbox.py). The choice of tool and its credentials stay with the worker.

## Self-hosting

One process keeps time and saves schedules in `~/.croncierge/schedules.db`. All clients share one agenda. [Protect access](docs/hosting.mdx#protect-access) before exposing the server beyond your machine. Keep secrets out of notes and context, and treat both as untrusted input.

[Contributing](CONTRIBUTING.md) &nbsp; · &nbsp; [Apache License 2.0](LICENSE)
