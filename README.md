# Croncierge 🔔

**Wake me later with this context.** Croncierge is a single-agenda [FastMCP](https://gofastmcp.com/docs/servers/events) server. A client schedules an alarm or recurrence. At the deadline Croncierge publishes a `schedule.fired` event. The subscribing host decides what to do next.

## Try it

Install [uv](https://docs.astral.sh/uv/) and run from this directory with Python 3.11 or newer.

```sh
uv run --locked python demo.py
```

The demo starts two loopback MCP servers. A worker opens a push stream. A different process schedules a callback and exits. Three seconds later the worker receives the event and calls the second server's `echo` tool. Both servers shut down when the demo ends.

For your own persistent agenda, run this in a terminal and leave it running.

```sh
uv run --locked croncierge
```

Connect an MCP client to `http://127.0.0.1:8765/mcp`. Try the demo against that process in a second terminal with `uv run --locked python demo.py --url http://127.0.0.1:8765/mcp`. The CLI stores schedules in `~/.croncierge/schedules.db`. Use `--db PATH` to change it. Run one server process per database. With `--stdio`, the timer runs only while the host keeps its subprocess alive.

## Schedule a callback

Call `create_schedule` with a name and a time. Names are labels and may repeat. The receipt includes a stable schedule ID and the next three occurrences when available.

```json
{
  "name": "Deployment watch",
  "when": "every 5m",
  "topic": "releases",
  "note": "Check the staging deploy.",
  "context": {"environment": "staging"}
}
```

| Use | `when` | Details |
| --- | --- | --- |
| Relative alarm | `in 20m` | Count from server time |
| Absolute alarm | `2027-04-15T09:00` | Set `timezone` to e.g. `America/New_York`, or include an offset in the timestamp |
| Interval | `every 5m` | First firing after one interval, or at an explicit `start` |
| Local cron | `0 9 * * 1-5` | Five fields and a required IANA `timezone` |

Use `s`, `m`, `h`, or `d` for elapsed durations. A day is 24 hours. Use cron for a fixed local time across DST. Both recurrence bounds, `start` and `until`, are inclusive ISO datetimes. For an ambiguous one-time local time, include the offset. A nonexistent time is rejected.

| Tool | Purpose |
| --- | --- |
| `preview_schedule` | Check times before saving |
| `create_schedule` | Add an alarm or recurrence |
| `list_schedules` | Find by topic or schedule ID, with optional pagination. Pass `include_paused=false` for active only |
| `update_schedule` | Set `paused` true or false, set `snooze_until` to an ISO time or `in 1h`, or replace topic, note or context |
| `cancel_schedule` | Remove future firings. An event that has already been claimed can still arrive |

Snoozing defers the next firing, then returns to the original cadence. Resume skips elapsed occurrences. To change the rule, cancel and recreate. Completed and cancelled schedules leave the list.

## Receive an event

The [MCP Events extension](https://modelcontextprotocol.io/extensions/events/overview) requires a compatible host. A tool call alone never subscribes anyone. Start the listener before the deadline. A different client can create the schedule and disappear.

```python
import asyncio
import os

from fastmcp import Client
from fastmcp_events import EventsClientExtension, subscribe_events


async def listen():
    async with Client(
        "http://127.0.0.1:8765/mcp",
        auth=os.getenv("CRONCIERGE_TOKEN"),
        extensions=[EventsClientExtension()],
    ) as client:
        async for event in subscribe_events(
            client, "schedule.fired", {"topic": "releases"}, delivery="push"
        ):
            print(event.event_id, event.data)


asyncio.run(listen())
```

Omit the filter for all callbacks, pass `{"schedule_id": "..."}` for one schedule, or pass `{"topic": "releases"}` for a group. Combined filters intersect. Each event carries `schedule_id`, `name`, `scheduled_for`, `topic`, `note`, and `context`. Topics are labels. Every authorized client of this server shares the same agenda.

Treat event data as untrusted. Keep credentials out of the note and context. Croncierge never takes a callback URL on a schedule, invokes another tool, or runs a model. A host can deduplicate deliveries by subscription and event ID.

## Private access and webhooks

For a quick local bearer-token test, set `CRONCIERGE_TOKEN` in the environment of both the server and client. For your own FastMCP auth provider, use `create_server(auth=provider)` and run the returned app with HTTP. All authenticated users have the same access. Protect the SQLite file and terminate TLS before exposing any remote endpoint.

Native webhook delivery requires HTTP, auth, and at least one operator-approved HTTPS origin. For local testing, set a persistent token and a separate encryption key. Keep both private and save the key across restarts.

```sh
export CRONCIERGE_TOKEN="$(openssl rand -hex 32)"
export CRONCIERGE_WEBHOOK_KEY="$(uv run --locked python -c 'from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())')"
uv run --locked croncierge --webhook-origin https://hooks.example.org
```

Replace the example origin with the actual host's callback origin. Repeat the flag to approve other origins. FastMCP verifies the endpoint and signs delivery. The CLI persists encrypted leases next to the agenda. The host must renew before each granted `refreshBefore` (maximum one day). Loopback/private destinations are disabled outside the isolated protocol tests.

## Delivery model

Schedules survive restart. A timer waits for the next deadline and wakes on edits, even when no client is connected. Elapsed deadlines during downtime are skipped. Firing is fire-and-forget. A crash between claiming and publishing can lose an event. The short in-memory MCP delivery buffer is reset on restart. Push requires a connected worker, polling requires a returning client, and a webhook requires a live receiver and unexpired lease. A new subscription starts from now. A disconnected host cannot start itself.

Run tests with `uv run --locked pytest`. This package pins FastMCP Events 4.2.11 because its API is experimental.
