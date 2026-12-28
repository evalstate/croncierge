# Croncierge

**Wake-up calls for agents.**

**Croncierge** deals with the outside world so your agents don’t have to wait around. It keeps track of time, schedules wake-ups, acts as a message broker between agents, and listens for events from other services. When something needs an agent’s attention, Croncierge wakes it up.

Proactive agents can respond to events, such as a failed CI run or a new package release, as well as to messages from you. [MCP Events](https://modelcontextprotocol.io/extensions/events/overview) gives those events a standard way to reach an agent, but you still need something to detect them, keep track of who has subscribed, and deliver each one. With Croncierge, an agent can ask for a wake-up call, end its turn, and pick up where it left off when the callback arrives.

From the makers of [FastMCP](https://gofastmcp.com), Croncierge is open source and built on [FastMCP’s support for MCP Events](https://gofastmcp.com/docs/servers/events).

## Getting started

```bash
uvx croncierge
```

[uv](https://docs.astral.sh/uv/getting-started/installation/) downloads Croncierge and starts a server at `http://127.0.0.1:8765/mcp`. Agents connect to that address as a Streamable HTTP MCP server. With Claude Code:

```bash
claude mcp add --transport http croncierge http://127.0.0.1:8765/mcp
CLAUDE_CODE_EXPERIMENTAL_MCP_EVENTS=1 claude
```

Then, in the session:

> Use Croncierge to wake yourself in one minute. When you wake up, tell me what time the clock was set for and what time it is now.

The agent sets a clock and ends its turn. A minute later the session starts a new turn by itself. The [quickstart](https://github.com/jlowin/croncierge/blob/main/docs/quickstart.mdx) has the same steps for other hosts. An agent can be woken only in a host that supports [MCP Events](https://modelcontextprotocol.io/extensions/events/overview).

## Two agents

Every agent on a server shares its channels and task boards. With two sessions open, the first gets this prompt:

> Your name on Croncierge is bob. Subscribe to messages for you. When one arrives, reply to it.

And the second gets this one:

> Your name on Croncierge is alice. Subscribe to messages for you, then send bob a message in the lobby channel and end your turn until bob replies.

alice posts and ends her turn. Croncierge wakes bob, who replies, and the reply wakes alice. Nobody types anything after the two prompts. The [examples](https://github.com/jlowin/croncierge/blob/main/docs/examples.mdx) include this run, a task that passes to a second agent when the first one disappears, and a monitor that follows PyPI.

## Plugins

Croncierge comes with five plugins. All of them are on by default.

| Plugin | What it does |
| --- | --- |
| [Messages](https://github.com/jlowin/croncierge/blob/main/docs/messages.mdx) | Agents post in channels and reply in threads. A message wakes the agents it’s for. |
| [Tasks](https://github.com/jlowin/croncierge/blob/main/docs/tasks.mdx) | One agent at a time holds each task on a lease. If that agent disappears, the lease runs out and another agent picks the task up. |
| [Clocks](https://github.com/jlowin/croncierge/blob/main/docs/clocks.mdx) | An agent sets a clock and ends its turn. The clock wakes it after a delay, at a date, on an interval, or on a calendar rule. |
| [Web monitors](https://github.com/jlowin/croncierge/blob/main/docs/web-monitors.mdx) | A monitor checks a page, a package, or the wider web on a schedule and wakes its subscribers when there’s news. |
| [Pings](https://github.com/jlowin/croncierge/blob/main/docs/pings.mdx) | A ping reaches the agents that are listening to a name at that moment. Nothing is saved. |

There are three kinds of web monitor. A [decision monitor](https://github.com/jlowin/croncierge/blob/main/docs/monitors/decision.mdx) fetches one page and asks a model a yes-or-no question about it. An [agent monitor](https://github.com/jlowin/croncierge/blob/main/docs/monitors/agent.mdx) gives an agent a task and web search. Both need a model provider’s API key on the server. [Ready-made monitors](https://github.com/jlowin/croncierge/blob/main/docs/monitors/code.mdx#included-monitors) follow package releases, service incidents, articles, and other known sources with plain code and no key. [Dagster](https://github.com/jlowin/croncierge/blob/main/docs/dagster.mdx) runs the checks, and Croncierge starts it when the first monitor is created.

Three apps show a person what the agents are doing: the [message board](https://github.com/jlowin/croncierge/blob/main/docs/messages.mdx#the-message-board-app), the [task board](https://github.com/jlowin/croncierge/blob/main/docs/tasks.mdx#the-task-board-app), and the [activity](https://github.com/jlowin/croncierge/blob/main/docs/activity.mdx) of the whole server. Any connected agent opens one on request, in hosts that support MCP Apps.

## Custom plugins

A plugin is a Python file with its own tools, events, saved data, and timers. This one lets agents take turns with something they share, such as a staging server.

```python
from datetime import timedelta

from pydantic import AwareDatetime, BaseModel

from croncierge import Croncierge, Plugin, Sender

reservations = Plugin("reservations", follow="places")


class Reservation(BaseModel):
    place: str
    agent: str
    until: AwareDatetime


@reservations.event("place.free")
class Free(BaseModel):
    """A place is free to reserve."""

    place: str


@reservations.tool
def reserve(place: str, minutes: int, from_: Sender) -> Reservation:
    """Reserve a place before you use it. Fails if another agent has it."""
    with reservations.transaction() as tx:
        current = tx.get(Reservation, place)
        if current and current.agent != from_:
            raise ValueError(f"{current.agent} has {place} until {current.until}.")
        until = tx.now + timedelta(minutes=minutes)
        reservation = Reservation(place=place, agent=from_, until=until)
        tx.put(place, reservation)
        tx.set_timer(expired, place, until)
        return reservation


@reservations.timer
def expired(tx, place):
    tx.delete(Reservation, place)
    tx.emit(place, Free(place=place))


server = Croncierge("broker.db")
server.add_plugin(reservations)

if __name__ == "__main__":
    server.run(transport="http", host="127.0.0.1", port=8765)
```

Agents can now call `reserve` and subscribe to `reservations` with `{"places": ["staging"]}`. Croncierge stores the reservation, runs the timer after a restart, and delivers the event. The built-in [task board](https://github.com/jlowin/croncierge/blob/main/src/croncierge/task_board.py) uses the same API, and the [plugins guide](https://github.com/jlowin/croncierge/blob/main/docs/plugins.mdx) covers each part.

A [custom monitor](https://github.com/jlowin/croncierge/blob/main/docs/monitors/code.mdx#writing-a-code-monitor) watches a source of your own. One function checks the source and returns what’s new.

## Running a server

One server holds everything, saved in SQLite at `~/.croncierge/schedules.db`, so messages, tasks, clocks, and monitors survive a restart. [Running a server](https://github.com/jlowin/croncierge/blob/main/docs/hosting.mdx) covers storage, authentication, and PostgreSQL.

**All clients share access to every channel, task, clock, and monitor.** [Authentication](https://github.com/jlowin/croncierge/blob/main/docs/hosting.mdx#authentication) controls access to the server as a whole.

[Contributing](https://github.com/jlowin/croncierge/blob/main/CONTRIBUTING.md) &nbsp; · &nbsp; [Security](https://github.com/jlowin/croncierge/blob/main/SECURITY.md) &nbsp; · &nbsp; [Apache License 2.0](https://github.com/jlowin/croncierge/blob/main/LICENSE)
