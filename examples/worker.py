"""The host owns the subscription, checks the callback and selects a fixed tool."""

import asyncio
import json
import os
import sys
from collections.abc import Callable
from contextlib import aclosing
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from fastmcp import Client
from fastmcp_events import EventsClientExtension, list_events, subscribe_events

from croncierge import EVENT, Fired, Schedule


async def schedule(url: str, request: dict, report: Callable) -> Schedule:
    """The scheduling client runs in a separate interpreter, with no inbox access."""
    child = await asyncio.create_subprocess_exec(
        sys.executable,
        str(Path(__file__).with_name("caller.py")),
        url,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
    )
    report("caller", pid=child.pid, request=request)
    try:
        output, _ = await child.communicate(json.dumps(request).encode())
    finally:
        if child.returncode is None:
            child.terminate()
            await child.wait()
    if child.returncode != 0:
        raise RuntimeError(
            f"The scheduling client exited with status {child.returncode}."
        )
    receipt = json.loads(output)
    saved = Schedule.model_validate(receipt["schedule"])
    report("exit", pid=child.pid, code=child.returncode, receipt=receipt)
    return saved


async def run(
    url: str,
    inbox: str,
    inbox_token: str,
    directory: Path,
    note: str,
    seconds: int,
    cancel: asyncio.Event,
    report: Callable,
) -> None:
    """Complete one handoff, or cancel it while the deadline is still pending."""
    run_id = uuid4().hex
    topic = f"review/{run_id[:12]}"
    async with (
        asyncio.timeout(seconds + 45),
        Client(
            url,
            auth=os.getenv("CRONCIERGE_TOKEN"),
            extensions=[EventsClientExtension()],
        ) as worker,
        Client(inbox, auth=inbox_token) as sink,
    ):
        events = await list_events(worker)
        tools = [tool.name for tool in await sink.list_tools()]
        if not any(e.name == EVENT and "push" in e.delivery for e in events):
            raise RuntimeError(
                "The connected server did not offer schedule.fired over push."
            )
        if "record_callback" not in tools:
            raise RuntimeError("The review inbox did not offer record_callback.")
        report(
            "connected",
            pid=os.getpid(),
            scheduler=url,
            inbox=inbox,
            events=[
                e.model_dump(mode="json", by_alias=True, exclude_none=True)
                for e in events
            ],
            tools=tools,
        )
        subscription = subscribe_events(
            worker, EVENT, {"topic": topic}, delivery="push"
        )
        async with (
            aclosing(aiter(subscription)) as stream,
            asyncio.TaskGroup() as tasks,
        ):
            incoming = tasks.create_task(anext(stream))
            # FastMCP sets its local cursor on the active push frame.
            while subscription.cursor is None:
                await asyncio.sleep(0.01)
            report("listening", topic=topic, cursor=subscription.cursor)
            request = {
                "name": "Release review",
                "when": f"in {seconds}s",
                "topic": topic,
                "note": note,
                "context": {"run_id": run_id},
            }
            saved = await schedule(url, request, report)
            if incoming.done() or saved.next_at <= datetime.now(UTC):
                raise RuntimeError(
                    "The deadline passed before caller exit. Try a longer delay."
                )
            stop = tasks.create_task(cancel.wait())
            await asyncio.wait({incoming, stop}, return_when=asyncio.FIRST_COMPLETED)
            stop.cancel()
            if cancel.is_set() and not incoming.done():
                result = await worker.call_tool(
                    "cancel_schedule", {"schedule_id": saved.id}
                )
                if result.data:
                    incoming.cancel()
                    report("cancelled", schedule_id=saved.id)
                    return
            event = await incoming
            received = datetime.now(UTC)
            expected = Fired.from_schedule(saved)
            if (
                event.name != EVENT
                or event.event_id != expected.event_id
                or Fired.model_validate(event.data) != expected
                or saved.context != request["context"]
                or saved.note != note
                or saved.topic != topic
            ):
                raise RuntimeError(
                    "Callback did not match this run. The inbox was left untouched."
                )
            envelope = event.model_dump(mode="json", by_alias=True, exclude_none=True)
            report(
                "received",
                event=envelope,
                latency_ms=round((received - saved.next_at).total_seconds() * 1000),
            )
            # The host chooses the tool. Payload fields never become instructions.
            result = await sink.call_tool("record_callback", {"event": envelope})
            path = directory / result.data
            if json.loads(path.read_text(encoding="utf-8")) != envelope:
                raise RuntimeError("The inbox file did not match the delivered event.")
            report("saved", path=str(path), event_id=event.event_id)
