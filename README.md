<p align="center">
  <img src="docs/images/croncierge.svg" width="960" alt="Croncierge · Wake-up calls for AI agents">
</p>

<p align="center">
  <a href="docs/quickstart.mdx"><b>Quickstart</b></a> &nbsp; · &nbsp;
  <a href="docs/schedules.mdx">Schedules</a> &nbsp; · &nbsp;
  <a href="docs/subscriptions.mdx">Subscriptions</a> &nbsp; · &nbsp;
  <a href="docs/hosting.mdx">Self-hosting</a> &nbsp; · &nbsp;
  <a href="https://github.com/jlowin/croncierge/actions/workflows/checks.yml">CI</a>
</p>

**Croncierge is a [FastMCP](https://gofastmcp.com/docs/servers/events) server that calls back on schedule.** Leave a time, a note, and the context another agent will need. The caller is free to check out. When the time comes, Croncierge publishes a `schedule.fired` event to subscribed MCP clients.

Suppose your release agent finishes a deployment at 9:00. You want fifteen minutes of traffic before you check the error rate. The agent leaves the build number with Croncierge and ends its session. At 9:15, a listening worker receives the number and calls a monitoring tool with its own credentials.

## See it happen

With [uv](https://docs.astral.sh/uv/getting-started/installation/) installed, run the demo locally. It starts two MCP servers on your machine and opens a live view in your browser. No API keys or cloud accounts are required.

```bash
git clone https://github.com/jlowin/croncierge.git
cd croncierge
uv run --locked croncierge dev demo
```

Enter a note you’ll recognize and choose **Schedule a callback**. Watch the caller exit while the countdown continues. When the worker receives the event, it calls `record_callback` on a second MCP server. That server writes the event to a local JSON file.

[![A live Croncierge run showing the caller exiting, the worker receiving the matching schedule ID, and the review inbox saving the event.](docs/images/live-callback.png)](docs/quickstart.mdx)

**Check the handoff yourself.** Expand *Caller exited* and *Worker received schedule.fired* to compare IDs and timestamps. Open the receipt in `.croncierge/demo/` to find your note. Try a second call and cancel it before the deadline. The inbox should have just the first file.

Press Ctrl+C in the terminal to stop the demo. The original `uv run --locked python demo.py` entry point works too. Use `--no-open` to choose your own browser, or `--once` for a JSON Lines trace.

## Keep a schedule

For your own agenda, start Croncierge in a terminal you can leave running. It needs one process and a SQLite file. By default, it listens at `http://127.0.0.1:8765/mcp` and saves schedules in `~/.croncierge/schedules.db`.

```bash
uv run --locked croncierge
```

**A schedule sets the time. A subscription tells the host which events to receive.** They can belong to different clients. Start the [example listener](examples/listen.py) in a second terminal and leave it connected.

```bash
uv run --locked python examples/listen.py --topic releases
```

Use the [three-terminal quickstart](docs/quickstart.mdx#run-each-part) to send a test alarm, or connect your own MCP client to the same URL.

Every [schedule](docs/schedules.mdx) needs a name and a time. A topic lets one subscription receive callbacks from many schedules. Here’s the request a release agent might send to `create_schedule`.

```json
{
  "name": "Check the error rate",
  "when": "in 15m",
  "topic": "releases",
  "note": "Compare with the previous release.",
  "context": {"build": 284, "environment": "production"}
}
```

| When to call | `when` | Timing |
| --- | --- | --- |
| Once, after a delay | `in 15m` | Count from server time |
| Once, at a local time | `2028-06-12T09:00` | Supply an IANA `timezone` or include an offset |
| Every ten minutes | `every 10m` | Set `start` for the first call and `until` for an optional end |
| Every weekday at nine | `0 9 * * 1-5` | Set `timezone` to a zone such as `America/New_York` |

Use `preview_schedule` to check up to three upcoming times, `list_schedules` to find an ID, `update_schedule` to pause, resume, or snooze, and `cancel_schedule` to end future calls. The [tool reference](docs/reference/tools.mdx) covers the exact inputs.

## Who answers?

Here’s the core of the [FastMCP worker](examples/worker.py). The worker subscribes to the `releases` topic, even if the callers that will use it haven’t started yet.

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
            print(event.event_id, event.data, flush=True)


if __name__ == "__main__":
    asyncio.run(listen())
```

A connected worker can receive **push** events. An authenticated host with a verified **webhook** can receive callbacks after the original session closes, as long as it keeps its lease current. Hosts can also **poll** with an event cursor. The [subscription guide](docs/subscriptions.mdx) shows how to listen for all callbacks, a single schedule, or one topic.

Croncierge keeps time independently of connected clients. It skips deadlines missed during downtime. A firing can go unheard if nobody is listening. A disconnected agent needs a host that can start a new session.

The host chooses what happens next. Treat notes and context as untrusted data. Croncierge accepts no per-job destinations or downstream credentials. All clients of one self-hosted server share an agenda. [Protect access](docs/hosting.mdx) before exposing it beyond your machine.

## Development

Croncierge supports Python 3.11 and later. CI runs on 3.14. The lockfile pins FastMCP 4.2.11 and its experimental Events API. Run the core checks locally with uv.

```bash
uv run --locked ruff format --check .
uv run --locked ruff check .
uv run --locked ty check
uv run --locked pytest -q --cov=src --cov-branch
```

[GitHub Actions](.github/workflows/checks.yml) also drives the live viewer in headless Chrome. With Google Chrome installed, run `uv run --locked --group browser pytest -q tests/test_demo.py` to include the browser test.

The [Mintlify documentation](docs/welcome.mdx) lives in [`docs/`](docs). With Node.js 22.20 or newer installed, run `uv run --locked croncierge dev docs` from the checkout to open a live preview. Both `dev` commands accept `--no-open`.

[Apache License 2.0](LICENSE)
