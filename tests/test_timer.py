"""The timer must wake on edits, run without readers, and recover from errors."""

import asyncio
from datetime import UTC, datetime, timedelta

from croncierge.runtime import Timer


async def test_edit_while_reading_the_next_deadline_is_not_lost():
    reading = asyncio.Event()
    finish = asyncio.Event()
    reconsidered = asyncio.Event()
    starts = []

    async def tick(now, started_at):
        starts.append(started_at)
        if len(starts) == 1:
            reading.set()
            await finish.wait()
            return now + timedelta(days=1)
        reconsidered.set()

    timer = Timer(tick)
    start = datetime.now(UTC)
    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        task = tasks.create_task(timer.run(start))
        await reading.wait()
        timer.changed.set()
        finish.set()
        await reconsidered.wait()
        task.cancel()
    assert starts == [start, start]


async def test_timer_drains_an_overdue_batch_before_waiting():
    drained = asyncio.Event()
    ticks = []

    async def tick(now, started_at):
        ticks.append(now)
        if len(ticks) <= 2:
            return now - timedelta(seconds=1)
        drained.set()

    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        task = tasks.create_task(Timer(tick).run(datetime.now(UTC)))
        await drained.wait()
        task.cancel()
    assert len(ticks) == 3


async def test_timer_recovers_after_a_failed_claim(caplog):
    recovered = asyncio.Event()
    failed = False

    async def tick(now, started_at):
        nonlocal failed
        if not failed:
            failed = True
            raise OSError("temporarily unavailable")
        recovered.set()

    async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
        task = tasks.create_task(Timer(tick).run(datetime.now(UTC)))
        await recovered.wait()
        task.cancel()
    assert "temporarily unavailable" in caplog.text
