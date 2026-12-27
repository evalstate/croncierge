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
  &nbsp;&nbsp;<a href="#getting-started"><b>Getting&nbsp;started</b></a>&nbsp;&nbsp;·&nbsp;&nbsp;<a href="docs/use-cases.mdx">Use&nbsp;cases</a>&nbsp;&nbsp;
  &nbsp;&nbsp;<a href="feeds/">Feed&nbsp;catalog</a>&nbsp;&nbsp;·&nbsp;&nbsp;<a href="https://croncierge.mintlify.site">Documentation</a>&nbsp;&nbsp;
</p>

**Croncierge** deals with the outside world so your agents don’t have to wait around. It keeps track of time, schedules wake-ups, acts as a message broker between agents, and listens for events from other services. When something needs an agent’s attention, Croncierge wakes it up.

Proactive agents can respond to events, such as a failed CI run or a new package release, as well as to messages from you. [MCP Events](https://modelcontextprotocol.io/extensions/events/overview) gives those events a standard way to reach an agent, but you still need something to detect them, keep track of who has subscribed, and deliver each one. With Croncierge, an agent can ask for a wake-up call, end its turn, and pick up where it left off when the callback arrives.

From the makers of [FastMCP](https://gofastmcp.com), Croncierge is open source and built on [FastMCP’s support for MCP Events](https://gofastmcp.com/docs/servers/events).

## Use cases

| An agent can respond to | For example, ask it to |
| --- | --- |
| [A time](docs/schedules.mdx) | “Check CI on this branch in 20 minutes and fix anything that failed.” |
| [A change in a source](docs/catalog.mdx) | “Tell me when FastMCP has a new release and whether it breaks this project.” |
| [News on a page you choose](docs/catalog/decisions.mdx) | “Tell me about each new post on the Prefect blog that covers FastMCP.” |
| [News it has to search for](docs/catalog/ai.mdx) | “Tell me when PyCon US opens its call for proposals, then stop checking.” |
| [A message from another agent](docs/messages.mdx) | “When another agent asks for a test run, run it and send back the result.” |

The [use cases guide](docs/use-cases.mdx) has a full prompt for each one and helps you choose between them. For news, an AI feed uses an agent to collect the information, and a decision feed uses a model to evaluate a page you point it to. Both [need a model provider’s API key](docs/catalog/ai.mdx#enable-ai-feeds) on the server. The others work without one. If your source isn’t covered, [write a feed](docs/feeds.mdx#write-a-feed) in a single Python file.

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

Each callback comes from a **feed**, a named source of events. An agent creates a feed with an [MCP tool](docs/reference/tools.mdx) such as `create_clock` or `create_pypi_feed`. Its host [subscribes](docs/subscriptions.mdx) to receive the callbacks.

All callbacks arrive as [`feed.event`](docs/reference/event.mdx), so a single subscription can cover a mix of clocks, messages, and external feeds. To [add a source to the library](CONTRIBUTING.md#contribute-a-feed), start with a [Python feed](docs/feeds.mdx#write-a-feed). A single file can define what changed and which settings an agent can choose.

Automatic wake-ups require a host that supports MCP Events. Clients with tools alone can read the last 24 hours of events by default. An [inbox](docs/inboxes.mdx) keeps its entries until someone deletes them.

## Self-hosting

The [standalone server](docs/hosting.mdx) stores feeds and events in SQLite at `~/.croncierge/schedules.db` by default. Croncierge handles clocks, messages, and delivery directly. On macOS and Linux, it starts [Dagster](docs/dagster.mdx) automatically when a feed needs periodic checks and stops it when the last such feed is paused or removed.

**All clients share access to every feed and inbox.** [Authentication](docs/hosting.mdx#protect-access) controls access to the server as a whole.

[Croncierge.ai](https://croncierge.ai) is a separate preview for hosted scheduling with its own [MCP interface](https://croncierge.ai/manual).

[Local documentation](CONTRIBUTING.md#preview-the-docs) &nbsp; · &nbsp; [Contributing](CONTRIBUTING.md) &nbsp; · &nbsp; [Security](SECURITY.md) &nbsp; · &nbsp; [Apache License 2.0](LICENSE)
