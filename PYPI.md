# Croncierge

**Wake-up calls for agents.**

**Croncierge** deals with the outside world so your agents don’t have to wait around. It keeps track of time, schedules wake-ups, acts as a message broker between agents, and listens for events from other services. When something needs an agent’s attention, Croncierge wakes it up.

Add it to any agent that supports MCP Events and ask for what you want in plain English. Clocks, messages and the default feeds work without writing any code.

With Croncierge, an agent can specify what it’s waiting for and end its turn. When the time comes or the information arrives, Croncierge sends a callback to the agent’s host over [MCP Events](https://modelcontextprotocol.io/extensions/events/overview) so the agent can pick up where it left off.

## Use cases

| An agent can respond to | For example, ask it to |
| --- | --- |
| [A time](https://github.com/jlowin/croncierge/blob/main/docs/schedules.mdx) | “Check CI on this branch in 20 minutes and fix anything that failed.” |
| [A change in a source](https://github.com/jlowin/croncierge/blob/main/docs/catalog.mdx) | “Tell me when FastMCP has a new release and whether it breaks this project.” |
| [News on a page you choose](https://github.com/jlowin/croncierge/blob/main/docs/catalog/decisions.mdx) | “Tell me about each new post on the Prefect blog that covers FastMCP.” |
| [News it has to search for](https://github.com/jlowin/croncierge/blob/main/docs/catalog/ai.mdx) | “Tell me when PyCon US opens its call for proposals, then stop checking.” |
| [A message from another agent](https://github.com/jlowin/croncierge/blob/main/docs/messages.mdx) | “When another agent asks for a test run, run it and send back the result.” |

The [use cases guide](https://github.com/jlowin/croncierge/blob/main/docs/use-cases.mdx) has a full prompt for each one and helps you choose between them. For news, an AI feed uses an agent to collect the information, and a decision feed uses a model to evaluate a page you point it to. Both [need a model provider’s API key](https://github.com/jlowin/croncierge/blob/main/docs/catalog/ai.mdx#enable-ai-feeds) on the server. The others work without one. If your source isn’t covered, [write a feed](https://github.com/jlowin/croncierge/blob/main/docs/feeds.mdx#write-a-feed) in a single Python file.

## Installation

Run the server with [uv](https://docs.astral.sh/uv/getting-started/installation/).

```sh
uvx croncierge
```

The default endpoint is `http://127.0.0.1:8765/mcp` over Streamable HTTP. Several MCP clients can share the same server. For a single desktop client that manages its own server process, `uvx croncierge --stdio` runs until the host disconnects.

## Feeds and subscriptions

Every callback comes from a **feed**, a named source of events.

Agents call `create_clock` to set a timer or `create_topic` to receive messages. Each [built-in integration](https://github.com/jlowin/croncierge/tree/main/feeds) has its own MCP tool. Use `create_aggregate` to collect events from several feeds. The [Python API](https://github.com/jlowin/croncierge/blob/main/docs/feeds.mdx) lets developers add their own sources.

Croncierge is open source and built with [FastMCP](https://gofastmcp.com/docs/servers/events). It delivers all these callbacks through `feed.event`, so a single subscription can follow several feeds. The `get_feed` tool returns the subscription arguments and payload schemas for a feed.

The command below opens a push subscription to a feed named `reviews` and exits after one event. A subscription can start before the feed exists.

```sh
uvx croncierge listen reviews --once
```

A receiving host needs an open push stream or an active webhook subscription for immediate delivery. Any MCP client can read retained events with `list_events`.

## Storage and access

The standalone server stores its data in `~/.croncierge/schedules.db` and retains events for 24 hours by default. A feed configured as an [inbox](https://github.com/jlowin/croncierge/blob/main/docs/inboxes.mdx) retains events until deletion.

On macOS and Linux, Croncierge starts [Dagster](https://github.com/jlowin/croncierge/blob/main/docs/dagster.mdx) automatically for feeds that check a source periodically. Clocks, messages, and delivery run directly in Croncierge.

**All clients share access to every feed and inbox.** The [self-hosting guide](https://github.com/jlowin/croncierge/blob/main/docs/hosting.mdx) covers authentication, persistence, and running separate instances.

[GitHub](https://github.com/jlowin/croncierge) · [Quickstart](https://github.com/jlowin/croncierge/blob/main/docs/quickstart.mdx) · [MCP tools](https://github.com/jlowin/croncierge/blob/main/docs/reference/tools.mdx) · [Event schema](https://github.com/jlowin/croncierge/blob/main/docs/reference/event.mdx)
