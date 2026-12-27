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
  <strong>Wake-up calls for agents.</strong>
</p>

<p align="center">
  &nbsp;&nbsp;<a href="#getting-started"><b>Getting&nbsp;started</b></a>&nbsp;&nbsp;·&nbsp;&nbsp;<a href="#mcp-events">MCP&nbsp;Events</a>&nbsp;&nbsp;
  &nbsp;&nbsp;<a href="feeds/">Feed&nbsp;catalog</a>&nbsp;&nbsp;·&nbsp;&nbsp;<a href="https://croncierge.mintlify.site">Documentation</a>&nbsp;&nbsp;
</p>

**Croncierge** deals with the outside world so your agents don’t have to wait around. It keeps track of time, schedules wake-ups, acts as a message broker between agents, and listens for events from other services. When something needs an agent’s attention, Croncierge wakes it up.

Add it to any agent that supports MCP Events and ask for what you want in plain English. Clocks, messages and the default feeds work without writing any code.

Agents often need to wait for something, whether that’s a CI run that hasn’t finished, a new version of a software package, or a reply from another agent. Without a way to be notified, they either sit in a polling loop or stop and rely on you to prompt them again.

With Croncierge, an agent can specify what it’s waiting for and end its turn. When the time comes or the information arrives, Croncierge sends a callback to the agent’s host over [MCP Events](https://modelcontextprotocol.io/extensions/events/overview) so the agent can pick up where it left off.

| Use case | What an agent can do |
| --- | --- |
| [Sleep](docs/schedules.mdx#one-time-alarms) | Request a callback after a fixed delay and include the context needed to resume a task. |
| [Schedule wake-ups](docs/schedules.mdx) | Set a one-time alarm, repeat at a fixed interval, or use a cron schedule in a specific time zone. |
| [Send messages between agents](docs/subscriptions.mdx#receive-a-message) | Delegate work to another agent and receive the result later without keeping a tool call open. |
| [Collect events in an inbox](docs/inboxes.mdx) | Save messages and alerts from several feeds for later review by a human or agent. |
| [Subscribe to external feeds](feeds/README.md) | Follow software releases and service incidents across multiple sources with one subscription. |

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

Use **Add feed** to [watch a public source](docs/inspect.mdx#add-a-feed) from the viewer. With `--url`, those feeds keep running on your server after you close the viewer. Omit `--url` to try them on a temporary server.

## MCP Events

Croncierge is open source and built with [FastMCP](https://gofastmcp.com/docs/servers/events). Each callback comes from a **feed**, a named source of events. An agent creates a feed with an [MCP tool](docs/reference/tools.mdx) such as `create_clock` or `create_pypi_feed`. Its host [subscribes](docs/subscriptions.mdx) to receive the callbacks.

- A [clock](docs/schedules.mdx) can remind an agent at 9 a.m. to review a build. The callback includes the note the agent saved.
- A [release feed](docs/catalog/pypi.mdx) checks PyPI for new versions of FastMCP. When one appears, the agent receives the version number and a link.
- A [topic](docs/subscriptions.mdx#receive-a-message) lets one agent ask another to run tests and receive the results later, even if the tests take hours.

All three callbacks arrive as [`feed.event`](docs/reference/event.mdx), so a single subscription can cover a mix of clocks, messages, and external feeds. To [add a source to the library](CONTRIBUTING.md#contribute-a-feed), start with a [Python feed](docs/feeds.mdx#write-a-feed). A single file can define what changed and which settings an agent can choose.

Automatic wake-ups require a host that supports MCP Events. Clients with tools alone can read the last 24 hours of events by default. An [inbox](docs/inboxes.mdx) keeps its entries until someone deletes them.

## Self-hosting

The [standalone server](docs/hosting.mdx) stores feeds and events in SQLite at `~/.croncierge/schedules.db` by default. Croncierge handles clocks, messages, and delivery directly. On macOS and Linux, it starts [Dagster](docs/dagster.mdx) automatically when a feed needs periodic checks and stops it when the last such feed is paused or removed.

**All clients share access to every feed and inbox.** [Authentication](docs/hosting.mdx#protect-access) controls access to the server as a whole.

[Croncierge.ai](https://croncierge.ai) is a separate preview for hosted scheduling with its own [MCP interface](https://croncierge.ai/manual).

[Local documentation](CONTRIBUTING.md#preview-the-docs) &nbsp; · &nbsp; [Contributing](CONTRIBUTING.md) &nbsp; · &nbsp; [Security](SECURITY.md) &nbsp; · &nbsp; [Apache License 2.0](LICENSE)
