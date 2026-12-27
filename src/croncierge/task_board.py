"""A task board where agents offer work and one agent at a time holds each task.

This uses only what any amenity can use, so it is also an example to copy.
"""

from datetime import datetime, timedelta
from pathlib import Path
from typing import Annotated, Literal
from uuid import uuid4

from fastmcp.tools import ToolResult
from pydantic import AwareDatetime, BaseModel, Field

from .amenities import Amenity, Transaction
from .events import Addressed
from .messages import Sender

PAGE = [
    Path(__file__).parent / "apps" / f"tasks.{kind}" for kind in ("html", "css", "js")
]
LEASE_MINUTES = 30
KEEP_FINISHED = timedelta(days=30)

Title = Annotated[str, Field(min_length=1, max_length=200, pattern=r"\S")]
Text = Annotated[str, Field(min_length=1, max_length=4096, pattern=r"\S")]
State = Literal["open", "claimed", "done", "cancelled"]


class Progress(BaseModel):
    agent: str
    text: str
    at: AwareDatetime


class Task(BaseModel):
    """A piece of work for one agent."""

    task_id: str = Field(default_factory=lambda: uuid4().hex)
    board: str
    title: str
    details: str | None = None
    created_by: str
    created_at: AwareDatetime
    to: list[str] | None = Field(None, description="Who may claim it. Null for anyone.")
    state: State = "open"
    holder: str | None = Field(None, description="Who has it, or who had it last.")
    lease_minutes: int = LEASE_MINUTES
    lease_until: AwareDatetime | None = None
    progress: list[Progress] = Field(default_factory=list)
    result: str | None = None
    finished_at: AwareDatetime | None = None


class Shown(BaseModel):
    """What the app draws. Listed tasks have only their last progress note."""

    boards: list[str]
    tasks: list[Task]
    open: Task | None


class TaskEvent(Addressed):
    """What every task event says. Call list_tasks for the rest."""

    task_id: str
    board: str
    title: str

    def for_subscription(
        self, board: str | None = None, agent: str | None = None
    ) -> "TaskEvent | None":
        """Select one board, and/or leave out events that aren't for this agent."""
        if board is not None and board != self.board:
            return None
        if agent is not None and (
            agent == self.from_ or (self.to is not None and agent not in self.to)
        ):
            return None
        return self


class TaskAvailable(TaskEvent):
    """A task is ready to claim, because it's new, was given back, or its lease ended."""

    reason: Literal["created", "released", "lease_ended"]


class LeaseEnding(TaskEvent):
    """The lease on a task you hold ends soon. Renew it if you are still working."""

    lease_until: AwareDatetime


class TaskFinished(TaskEvent):
    """A task you created is done, or a task you hold was cancelled."""

    state: Literal["done", "cancelled"]
    result: str


def task_board(lease_minutes: int = LEASE_MINUTES) -> Amenity:
    """Build the task board. lease_minutes applies to agents that don't choose one."""
    default = lease_minutes
    tasks = Amenity(
        "tasks",
        instructions=(
            "Work that exactly one agent should do: create_task offers it on a board, "
            "claim_task takes it for a limited time, and finish_task reports the result "
            'to whoever asked. A worker subscribes to feed.event once, e.g. {"agent":'
            '"fixer","feeds":["reviews"]}, to hear about new tasks on the reviews board, '
            "warnings before its leases end, and messages for it. list_tasks shows a "
            "board, whether or not you subscribe."
        ),
    )
    tasks.event("task.available")(TaskAvailable)
    tasks.event("task.lease_ending")(LeaseEnding)
    tasks.event("task.finished")(TaskFinished)
    page = tasks.page("Task board", *PAGE)

    @tasks.tool(annotations={"destructiveHint": False, "idempotentHint": False})
    def create_task(
        board: Annotated[
            str,
            Field(
                description="Where to offer it, e.g. reviews. A new name creates it."
            ),
        ],
        title: Title,
        from_: Sender,
        details: Annotated[
            Text | None,
            Field(description="What to do, and what a finished result looks like."),
        ] = None,
        to: Annotated[
            list[str] | None,
            Field(
                min_length=1,
                description="Agents who may claim it. Omit to let any agent.",
            ),
        ] = None,
    ) -> Task:
        """Offer work that exactly one agent should do. Subscribe with your name first,
        and you are woken with task.finished."""
        with tasks.transaction() as tx:
            task = Task(
                board=board,
                title=title,
                details=details,
                created_by=from_,
                created_at=tx.now,
                to=to,
            )
            offer(tx, task, "created")
            return task

    @tasks.tool(annotations={"destructiveHint": False, "idempotentHint": True})
    def claim_task(
        task_id: str,
        from_: Sender,
        lease_minutes: Annotated[
            int | None,
            Field(
                ge=1,
                le=10080,
                description="How long you can hold it before you have to renew. "
                f"Omit for {default}, or for the length you chose before.",
            ),
        ] = None,
    ) -> Task:
        """Take a task before you start on it. This fails if another agent holds it. Call
        it again to renew. If your lease ends, the task is offered to others."""
        with tasks.transaction() as tx:
            task = unfinished(tx, task_id)
            if task.state == "claimed" and task.holder != from_:
                raise ValueError(f"{task.holder} holds this task until {ends(task)}.")
            if task.to is not None and from_ not in task.to:
                raise ValueError(f"This task is for {', '.join(task.to)}.")
            if task.holder != from_:
                task.holder, task.lease_minutes = from_, default
            if lease_minutes is not None:
                task.lease_minutes = lease_minutes
            renew(tx, task)
            return task

    @tasks.tool(annotations={"destructiveHint": False, "idempotentHint": False})
    def update_task(
        task_id: str,
        text: Annotated[Text, Field(description="What you have done so far.")],
        from_: Sender,
    ) -> Task:
        """Report progress on a task you hold. This also renews your lease, and wakes
        nobody. Call it between steps of long work."""
        with tasks.transaction() as tx:
            task = held(tx, task_id, from_)
            note = Progress(agent=from_, text=text, at=tx.now)
            task.progress = [*task.progress, note][-50:]
            renew(tx, task)
            return task

    @tasks.tool(annotations={"destructiveHint": False, "idempotentHint": False})
    def finish_task(
        task_id: str,
        result: Annotated[
            Text, Field(description="The result, or why you are giving it back.")
        ],
        from_: Sender,
        release: Annotated[
            bool, Field(description="Give the task back unfinished.")
        ] = False,
    ) -> Task:
        """Finish a task you hold and wake whoever created it. This still works after your
        lease ends, unless another agent has claimed the task. The creator can call it on
        a task someone else holds, or nobody does, to cancel it."""
        with tasks.transaction() as tx:
            task = unfinished(tx, task_id)
            cancel = task.created_by == from_ != task.holder
            if cancel and release:
                raise ValueError("Only the agent that holds a task can give it back.")
            if not cancel:
                task = held(tx, task_id, from_)
            stop_timers(tx, task)
            task.lease_until = None
            if release:
                note = Progress(agent=from_, text=result, at=tx.now)
                task.progress = [*task.progress, note][-50:]
                task.holder = None
                offer(tx, task, "released", from_=from_)
                return task
            wake = task.created_by
            if cancel:
                wake = task.holder if task.state == "claimed" else None
            state: Literal["done", "cancelled"] = "cancelled" if cancel else "done"
            task.state, task.result, task.finished_at = state, result, tx.now
            tx.put(task.task_id, task, keep=KEEP_FINISHED)
            tx.emit(
                task.board,
                TaskFinished(
                    from_=from_,
                    to=[wake] if wake else [],
                    task_id=task.task_id,
                    board=task.board,
                    title=task.title,
                    state=state,
                    result=result,
                ),
            )
            return task

    @tasks.tool(annotations={"readOnlyHint": True})
    def list_tasks(
        board: str | None = None,
        state: Annotated[
            State | None, Field(description="Omit for open and claimed tasks.")
        ] = None,
        limit: Annotated[int, Field(ge=1, le=100)] = 50,
        offset: Annotated[int, Field(ge=0)] = 0,
    ) -> list[Task]:
        """See the tasks on one board or all of them, oldest first, with who holds each
        one and its progress. Find work to claim with state="open"."""
        fields = {"board": board} if board is not None else {}
        with tasks.transaction(write=False) as tx:
            if state is not None:
                found = tx.find(Task, state=state, **fields)
            else:
                found = tx.find(Task, state="open", **fields)
                found += tx.find(Task, state="claimed", **fields)
                found.sort(key=lambda task: task.created_at)
        return found[offset : offset + limit]

    @tasks.tool(annotations={"readOnlyHint": True}, meta=page)
    def show_tasks(
        board: Annotated[
            str | None, Field(description="Show one board. Omit for all of them.")
        ] = None,
        task: Annotated[
            str | None, Field(description="Open one task, by its task_id.")
        ] = None,
    ) -> ToolResult:
        """Show the task board to a person as an app they can browse and leave open: who
        holds each task, how long the lease has left, and what finished lately. Use this
        when someone asks to see the tasks. The result's text says the same, so you can
        show that if your host doesn't display apps. To find work, use list_tasks."""
        fields = {"board": board} if board is not None else {}
        with tasks.transaction(write=False) as tx:
            opened = tx.get(Task, task) if task is not None else None
            if task is not None and opened is None:
                raise ValueError("Task not found. Call list_tasks for current ones.")
            finished = [
                *tx.recent(Task, limit=20, state="done", **fields).records,
                *tx.recent(Task, limit=20, state="cancelled", **fields).records,
            ]
            finished.sort(key=lambda t: t.finished_at or t.created_at, reverse=True)
            listed = [
                *tx.find(Task, state="claimed", **fields),
                *tx.find(Task, state="open", **fields),
                *finished[:20],
            ]
            shown = Shown(
                boards=tx.feeds(), tasks=[brief(t) for t in listed], open=opened
            )
            text = as_text(shown, tx.now)
        return ToolResult(
            content=text, structured_content=shown.model_dump(mode="json")
        )

    @tasks.timer
    def lease_ending(tx: Transaction, task_id: str) -> None:
        task = tx.get(Task, task_id)
        # After downtime both timers can be due. lease_ended runs next.
        if task and task.holder and task.lease_until and tx.now < task.lease_until:
            tx.emit(
                task.board,
                LeaseEnding(
                    to=[task.holder],
                    task_id=task.task_id,
                    board=task.board,
                    title=task.title,
                    lease_until=task.lease_until,
                ),
            )

    @tasks.timer
    def lease_ended(tx: Transaction, task_id: str) -> None:
        if task := tx.get(Task, task_id):
            task.lease_until = None
            offer(tx, task, "lease_ended")

    @tasks.on_delete
    def board_deleted(tx: Transaction, board: str) -> None:
        for task in tx.find(Task, board=board):
            stop_timers(tx, task)
            tx.delete(Task, task.task_id)

    def offer(
        tx: Transaction,
        task: Task,
        reason: Literal["created", "released", "lease_ended"],
        from_: str | None = None,
    ) -> None:
        task.state = "open"
        tx.put(task.task_id, task)
        tx.emit(
            task.board,
            TaskAvailable(
                from_=task.created_by if reason == "created" else from_,
                to=task.to,
                task_id=task.task_id,
                board=task.board,
                title=task.title,
                reason=reason,
            ),
        )

    def renew(tx: Transaction, task: Task) -> None:
        lease = timedelta(minutes=task.lease_minutes)
        task.state, task.lease_until = "claimed", tx.now + lease
        tx.put(task.task_id, task)
        # Five minutes before the end of a 30-minute lease.
        tx.set_timer(lease_ending, task.task_id, task.lease_until - lease / 6)
        tx.set_timer(lease_ended, task.task_id, task.lease_until)

    def stop_timers(tx: Transaction, task: Task) -> None:
        tx.cancel_timer(lease_ending, task.task_id)
        tx.cancel_timer(lease_ended, task.task_id)

    return tasks


def brief(task: Task) -> Task:
    return task.model_copy(update={"progress": task.progress[-1:]})


def as_text(shown: Shown, now: datetime) -> str:
    """The tasks on show, for a model to read or for a host without apps."""
    if task := shown.open:
        notes = [
            f"  {n.at:%b %d %H:%M} UTC, {n.agent}: {n.text}" for n in task.progress
        ]
        result = [f"Result: {task.result}"] if task.result else []
        return "\n".join([line(task, now), task.details or "", *notes, *result])
    groups = {
        "In progress": [t for t in shown.tasks if t.state == "claimed"],
        "Open": [t for t in shown.tasks if t.state == "open"],
        "Finished lately": [t for t in shown.tasks if t.state in ("done", "cancelled")],
    }
    return "\n\n".join(
        "\n".join([f"{name} ({len(found)})", *(line(task, now) for task in found)])
        for name, found in groups.items()
    )


def line(task: Task, now: datetime) -> str:
    facts = [f"board {task.board}", f"from {task.created_by}"]
    if task.to:
        facts.append(f"for {', '.join(task.to)}")
    if task.state == "claimed" and task.lease_until:
        minutes = max(int((task.lease_until - now).total_seconds() // 60), 0)
        facts.append(f"held by {task.holder}, {minutes} min left on the lease")
    if task.state == "done":
        facts.append(f"done by {task.holder}")
    if task.state == "cancelled":
        facts.append("cancelled")
    latest = task.result or (task.progress[-1].text if task.progress else "")
    return f"- {task.title} ({', '.join(facts)}, ID {task.task_id})" + (
        f": {latest[:200]}" if latest else ""
    )


def unfinished(tx: Transaction, task_id: str) -> Task:
    task = tx.get(Task, task_id)
    if task is None:
        raise ValueError("Task not found. Call list_tasks for current ones.")
    if task.state in ("done", "cancelled"):
        raise ValueError(f"This task is already {task.state}.")
    return task


def held(tx: Transaction, task_id: str, agent: str) -> Task:
    """An agent whose lease ended keeps its claim until another agent takes the task."""
    task = unfinished(tx, task_id)
    if task.holder == agent:
        return task
    if task.state == "claimed":
        raise ValueError(f"{task.holder} holds this task until {ends(task)}.")
    raise ValueError("Claim this task first.")


def ends(task: Task) -> str:
    until: datetime | None = task.lease_until
    return until.isoformat(timespec="seconds") if until else "it's finished"
