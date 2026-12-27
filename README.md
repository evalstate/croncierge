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

Add it to any agent that supports MCP Events and ask for what you want in plain English. Clocks, messages and the default feeds work without writing any code.

With Croncierge, an agent can specify what it’s waiting for and end its turn. When the time comes or the information arrives, Croncierge sends a callback to the agent’s host over [MCP Events](https://modelcontextprotocol.io/extensions/events/overview) so the agent can pick up where it left off.

## What an agent can wait for

**A time.** The agent leaves itself a note, ends its turn, and gets the note back when the [clock](docs/schedules.mdx) fires. Clocks can fire once, repeat, or follow a calendar.

> Use Croncierge to wake yourself in 20 minutes. When you wake up, check whether CI passed on this branch and fix anything that failed.

**A change.** Croncierge checks a source on a schedule and stays quiet until there’s news. If you know the source, use a [built-in feed](docs/catalog.mdx) for releases, incidents, and more. If you know the page but reading it takes judgment, use a [decision feed](docs/catalog/decisions.mdx). If you’d have to search for it, an [agent feed](docs/catalog/agent.mdx) does the searching.

> Use Croncierge’s agent feed to check once a day whether PyCon US has opened its call for proposals. Tell me the deadline and the link when it opens, then stop.

**Another agent.** One agent [sends a message](docs/messages.mdx) to a topic, and every agent subscribed to that topic wakes up with it. The sender can stop as soon as it has asked, even if the work takes hours.

> Use Croncierge to ask the agent on `test-requests` to run the timing tests and send the result to `test-results`. End your turn until the result arrives.

Every one of these is a **feed**, so a single subscription can follow any mix of them, and an [inbox](docs/inboxes.mdx) can hold them until someone is ready. The [use cases guide](docs/use-cases.mdx) has more prompts to try. If your source isn’t covered, [write a feed](docs/feeds.mdx#write-a-feed) in a single Python file.

Clocks, messages, releases, and incidents need no model or API key. Decision and agent feeds [need a model provider’s key](docs/catalog/agent.mdx#enable-agent-feeds) on the server.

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

All callbacks arrive as [`feed.event`](docs/reference/event.mdx), so a single subscription can cover a mix of clocks, messages, and external feeds. To [add a source to the library](CONTRIBUTING.md#contribute-a-feed), start with a [Python feed](docs/feeds.mdx#write-a-feed). A single file can define what changed and which settings an agent can choose.

Automatic wake-ups require a host that supports MCP Events. Clients with tools alone can read the last 24 hours of events by default. An [inbox](docs/inboxes.mdx) keeps its entries until someone deletes them.

## Self-hosting

The [standalone server](docs/hosting.mdx) stores feeds and events in SQLite at `~/.croncierge/schedules.db` by default. Croncierge handles clocks, messages, and delivery directly. On macOS and Linux, it starts [Dagster](docs/dagster.mdx) automatically when a feed needs periodic checks and stops it when the last such feed is paused or removed.

**All clients share access to every feed and inbox.** [Authentication](docs/hosting.mdx#protect-access) controls access to the server as a whole.

[Croncierge.ai](https://croncierge.ai) is a separate preview for hosted scheduling with its own [MCP interface](https://croncierge.ai/manual).

[Local documentation](CONTRIBUTING.md#preview-the-docs) &nbsp; · &nbsp; [Contributing](CONTRIBUTING.md) &nbsp; · &nbsp; [Security](SECURITY.md) &nbsp; · &nbsp; [Apache License 2.0](LICENSE)
