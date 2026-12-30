"""A task board where agents offer work and one agent at a time holds each task.

This uses only what any plugin can use, so it is also an example to copy.
"""

from datetime import datetime, timedelta
from pathlib import Path
from typing import Annotated, Any, Literal
from uuid import uuid4

from fastmcp.tools import ToolResult
from pydantic import AwareDatetime, BaseModel, Field

from .events import Addressed, Event
from .message_board import Messages
from .messages import Sender
from .plugins import Plugin, Transaction

PAGE = [
    Path(__file__).parent / "apps" / f"tasks.{kind}" for kind in ("html", "css", "js")
]
LEASE_MINUTES = 30
KEEP_FINISHED = timedelta(days=30)

Title = Annotated[str, Field(min_length=1, max_length=200, pattern=r"\S")]
Text = Annotated[str, Field(min_length=1, max_length=4096, pattern=r"\S")]
Agent = Annotated[
    str, Field(min_length=1, max_length=96, pattern=r"^[a-zA-Z0-9_][a-zA-Z0-9._/-]*$")
]
Label = Annotated[str, Field(min_length=1, max_length=50, pattern=r"\S")]
Labels = Annotated[
    list[Label],
    Field(max_length=20, description="Short names to sort and find tasks by."),
]
Status = Literal["blocked", "ready", "in_progress", "done"]
Reason = Literal["created", "assigned", "unblocked", "released", "lease_ended"]
BlockedBy = Annotated[
    list[str],
    Field(max_length=50, description="IDs of tasks that have to finish first."),
]


class Update(BaseModel):
    agent: str
    text: str
    at: AwareDatetime


class TaskRecord(BaseModel):
    """What is saved. A task's status is worked out from this, never stored."""

    task_id: str = Field(default_factory=lambda: uuid4().hex)
    board: str
    title: str
    description: str | None = None
    labels: list[str] = Field(default_factory=list)
    created_by: str
    created_at: AwareDatetime
    message_id: str | None = None
    assignee: str | None = None
    # Who has it, or had it last. It can finish late if nobody else took over.
    holder: str | None = None
    claimed: bool = False
    # None holds it until it's finished.
    lease_minutes: int | None
    lease_until: AwareDatetime | None = None
    blocked_by: list[str] = Field(default_factory=list)
    blocker: Update | None = None
    updates: list[Update] = Field(default_factory=list)
    update_count: int = 0
    finished: bool = False
    finished_at: AwareDatetime | None = None
    cancelled: bool = False
    result: str | None = None


class Dependency(BaseModel):
    task_id: str
    title: str
    status: Status


class Task(BaseModel):
    """A piece of work for one agent."""

    task_id: str
    board: str
    title: str
    description: str | None
    labels: list[str]
    status: Status = Field(
        description="blocked by another task or a stated blocker, ready to claim, "
        "in_progress while an agent holds it, or done."
    )
    created_by: str
    created_at: AwareDatetime
    message_id: str | None = Field(
        description="The message that led to it. read_thread shows the conversation."
    )
    assignee: str | None = Field(description="The only agent who may claim it, if set.")
    holder: str | None = Field(description="Who has claimed it. Null while it's ready.")
    lease_minutes: int | None = Field(description="Null if held without a lease.")
    lease_until: AwareDatetime | None
    blocked_by: list[Dependency]
    blocker: Update | None = Field(description="Why the work can't go on, as stated.")
    updates: list[Update]
    update_count: int
    result: str | None
    cancelled: bool
    finished_at: AwareDatetime | None


class Created(Task):
    subscription: dict[str, Any] = Field(
        description="Subscribe with this, if you haven't, to be woken when it's done."
    )


class Quote(BaseModel):
    """The message that led to a task."""

    channel: str
    agent: str | None
    text: str
    at: AwareDatetime


class Shown(BaseModel):
    """What the app draws. Listed tasks have only their latest update."""

    boards: list[str]
    tasks: list[Task]
    open: Task | None
    message: Quote | None


class TaskEvent(Addressed):
    """What every task event says. Call list_tasks with the task_id for the rest."""

    task_id: str
    board: str
    title: str
    labels: list[str]


class TaskAvailable(TaskEvent):
    """A task is ready to work on. If you already hold it, carry on: you have a new
    lease. Otherwise claim it first."""

    reason: Reason
    holder: str | None = None
    note: str | None = None


class TaskBlocked(TaskEvent):
    """A task you created or hold can't go on. Your lease on it has stopped."""

    blocker: str


class LeaseEnding(TaskEvent):
    """The lease on a task you hold ends soon, or now if it was assigned to another
    agent. Renew it if you are still working and the reason is expiring."""

    reason: Literal["expiring", "reassigned"]
    lease_until: AwareDatetime


class TaskFinished(TaskEvent):
    """A task you created or hold is done or was cancelled."""

    cancelled: bool
    result: str


INSTRUCTIONS = (
    "Work that exactly one agent should do: create_task offers it on a board, "
    "claim_task takes it for a limited time, and finish_task reports the result "
    "to whoever asked. If a message led to the work, pass its message_id, and the "
    "result is posted in its thread too. Use blocked_by for work that has to wait for other tasks. "
    'A worker subscribes to tasks once, e.g. {"agent":"fixer","boards":'
    '["reviews"]}, to hear about new tasks on the reviews board, tasks assigned to '
    "it, and warnings before its leases end. list_tasks shows a "
    "board, whether or not you subscribe, so call it to catch up after you were away. If you can't go on, call update_task "
    "with blocked=true and say what you need. show_tasks opens an app where a person "
    "can follow the tasks."
)


def labeled(
    event: Event,
    boards: list[str] | None = None,
    labels: Annotated[
        Labels | None,
        Field(description="Narrow open tasks to those with any of these labels."),
    ] = None,
) -> bool | None:
    if not labels:
        return None
    found = event.payload.get("labels")
    if not isinstance(found, list) or not set(labels).intersection(found):
        return False
    # On their own, labels cover every board.
    return True if boards is None and event.payload.get("to") is None else None


class Tasks(Plugin):
    """Boards of work that one agent at a time holds."""

    def __init__(self, *, lease_minutes: int | None = LEASE_MINUTES) -> None:
        """
        Args:
            lease_minutes: How long an agent holds a task if it doesn't say. Pass None to
                let agents hold tasks without a lease.
        """
        super().__init__(
            "tasks", instructions=INSTRUCTIONS, retention=None, follow="boards"
        )
        _build(self, lease_minutes)


def _build(tasks: Plugin, default: int | None) -> None:
    tasks.event("task.available")(TaskAvailable)
    tasks.event("task.blocked")(TaskBlocked)
    tasks.event("task.lease_ending")(LeaseEnding)
    tasks.event("task.finished")(TaskFinished)
    tasks.filter(labeled)
    page = tasks.page("Task board", *PAGE)

    @tasks.tool(
        annotations={"destructiveHint": False, "idempotentHint": False},
        output_schema=None,
    )
    def create_task(
        board: Annotated[
            str,
            Field(
                description="Where to offer it, e.g. reviews. A new name creates it."
            ),
        ],
        title: Title,
        from_: Sender,
        description: Annotated[
            Text | None,
            Field(description="What to do, and what a finished result looks like."),
        ] = None,
        assignee: Annotated[
            Agent | None,
            Field(description="Who should do it. Omit to let any agent claim it."),
        ] = None,
        blocked_by: BlockedBy | None = None,
        labels: Labels | None = None,
        message_id: Annotated[
            str | None,
            Field(
                min_length=1,
                max_length=512,
                description="Event ID of the message that led to this. Its thread gets a "
                "reply now, which wakes nobody, and another one with the result.",
            ),
        ] = None,
    ) -> Created:
        """Offer work that exactly one agent should do. Agents are woken once nothing
        blocks it. subscription in the result wakes you with task.finished."""
        with tasks.transaction() as tx:
            task = TaskRecord(
                board=board,
                title=title,
                description=description,
                labels=list(dict.fromkeys(labels or [])),
                created_by=from_,
                created_at=tx.now,
                message_id=message_id,
                assignee=assignee,
                lease_minutes=default,
            )
            depend(tx, task, blocked_by or [])
            settle(tx, task, "created", from_=from_)
            if message_id is not None:
                answer(task, f"Created a task on {board}: {title}", from_, [])
            subscription = {"name": tasks.name, "arguments": {"agent": from_}}
            return Created(**dict(view(tx, task)), subscription=subscription)

    @tasks.tool(
        annotations={"destructiveHint": False, "idempotentHint": True},
        output_schema=None,
    )
    def claim_task(
        task_id: str,
        from_: Sender,
        lease_minutes: Annotated[
            int | None,
            Field(
                ge=0,
                le=10080,
                description="How long you can hold it before you have to renew. "
                f"Omit for {default or 'no lease'}, or for what you chose before. 0 holds "
                "it until you finish, so nobody takes over if you disappear.",
            ),
        ] = None,
    ) -> Task:
        """Take a task before you start on it. This fails if it's blocked, another agent
        holds it, or it's assigned to another agent. Call it again to renew. If your lease
        ends, the task is offered again."""
        with tasks.transaction() as tx:
            task = unfinished(tx, task_id)
            if task.assignee not in (None, from_):
                raise ValueError(f"This task is assigned to {task.assignee}.")
            state = status_of(tx, task)
            if state == "in_progress" and task.holder != from_:
                raise ValueError(held_by(task))
            if state == "blocked":
                raise ValueError(f"This task is blocked. {waiting_for(tx, task)}")
            if task.holder != from_:
                task.holder, task.lease_minutes = from_, default
            if lease_minutes is not None:
                task.lease_minutes = lease_minutes or None
            renew(tx, task)
            return view(tx, task)

    @tasks.tool(
        annotations={"destructiveHint": False, "idempotentHint": False},
        output_schema=None,
    )
    def update_task(
        task_id: str,
        from_: Sender,
        text: Annotated[
            Text | None,
            Field(description="What you have done, what you need, or the answer."),
        ] = None,
        blocked: Annotated[
            bool | None,
            Field(
                description="true if work can't go on, with the reason in text. This stops "
                "your lease and wakes the creator. false once it can go on, which wakes "
                "whoever holds the task."
            ),
        ] = None,
        assignee: Annotated[
            Agent | Literal[""] | None,
            Field(
                description="Hand it to another agent, or pass an empty string to open it."
            ),
        ] = None,
        blocked_by: Annotated[
            BlockedBy | None, Field(description="Replaces the list of task IDs.")
        ] = None,
        labels: Annotated[
            Labels | None, Field(description="Replaces the labels.")
        ] = None,
    ) -> Task:
        """Report progress on a task you hold, which renews your lease and wakes nobody.
        Call it between steps of long work. The creator, the assignee, and the holder can
        also change what blocks the task, who should do it, and its labels."""
        with tasks.transaction() as tx:
            task = unfinished(tx, task_id)
            settings = (blocked, assignee, blocked_by, labels)
            changes = any(value is not None for value in settings)
            if text is None and (blocked or not changes):
                raise ValueError("Say what happened in text.")
            if from_ != task.created_by and not (changes and from_ == task.assignee):
                holds(tx, task, from_)
            if text is not None:
                note(tx, task, from_, text)
            if labels is not None:
                task.labels = list(dict.fromkeys(labels))
            before = status_of(tx, task)
            if blocked_by is not None:
                depend(tx, task, blocked_by)
            if blocked is not None:
                task.blocker = task.updates[-1] if blocked else None
            moved = assignee is not None and (assignee or None) != task.assignee
            if moved:
                task.assignee = assignee or None
                dismiss(tx, task)
            after = status_of(tx, task)
            if after == "blocked":
                if before == "ready" and from_ != task.holder:
                    # Its lease had already ended, so it has no place to keep.
                    task.holder = None
                affected = {task.holder} if before == "in_progress" else set()
                if blocked:
                    affected.add(task.created_by)
                if affected := affected - {None, from_}:
                    emit_blocked(tx, task, affected, waiting_for(tx, task), from_)
                stop(tx, task)
                tx.put(task.task_id, task)
            elif before == "blocked":
                settle(tx, task, "unblocked", note=text)
            elif moved and after == "ready":
                settle(tx, task, "assigned", from_=from_, note=text)
            elif from_ == task.holder:
                renew(tx, task)
            else:
                tx.put(task.task_id, task)
            return view(tx, task)

    @tasks.tool(
        annotations={"destructiveHint": False, "idempotentHint": False},
        output_schema=None,
    )
    def finish_task(
        task_id: str,
        result: Annotated[
            Text, Field(description="The result, or why you are stopping.")
        ],
        from_: Sender,
        outcome: Annotated[
            Literal["done", "released", "cancelled"],
            Field(
                description="released gives a task back unfinished. Its creator can also "
                "use it to take the task from its holder. Only the creator can choose "
                "cancelled."
            ),
        ] = "done",
    ) -> Task:
        """Finish a task you hold or created. This wakes whoever created it, and offers the
        tasks that were waiting for it. It still works after your lease ends, unless
        another agent has claimed the task."""
        with tasks.transaction() as tx:
            task = unfinished(tx, task_id)
            if outcome == "cancelled" and from_ != task.created_by:
                raise ValueError(f"Only {task.created_by}, who created it, can cancel.")
            if from_ != task.created_by:
                holds(tx, task, from_)
            if outcome == "released":
                if task.holder is None:
                    raise ValueError("Nobody holds this task.")
                note(tx, task, from_, result)
                if task.claimed and task.holder != from_:
                    warn(tx, task, "reassigned", tx.now)
                task.holder = None
                settle(tx, task, "released", from_=from_, note=result)
                return view(tx, task)
            active = status_of(tx, task) in ("in_progress", "blocked")
            wake = {task.created_by, *([task.holder] if active and task.holder else [])}
            stop(tx, task)
            task.finished, task.finished_at = True, tx.now
            task.cancelled, task.result = outcome == "cancelled", result
            task.blocker = None
            tx.put(task.task_id, task, keep=KEEP_FINISHED)
            tx.emit(
                task.board,
                TaskFinished(
                    from_=from_,
                    to=sorted(wake - {from_}),
                    cancelled=task.cancelled,
                    result=result,
                    **about(task),
                ),
            )
            if task.message_id is not None:
                post_result(task, task.message_id, from_, skip=wake)
            for waiting in dependents(tx, task):
                if task.cancelled:
                    lose(tx, waiting, task, f"was cancelled: {result}")
                elif status_of(tx, waiting) != "blocked":
                    settle(tx, waiting, "unblocked", note=f"{task.title} is done.")
            return view(tx, task)

    @tasks.tool(annotations={"readOnlyHint": True})
    def list_tasks(
        board: str | None = None,
        status: Annotated[
            Status | None, Field(description="Omit for everything that isn't done.")
        ] = None,
        task_id: Annotated[
            str | None, Field(description="Only this task, with all its updates.")
        ] = None,
        label: Annotated[
            str | None, Field(description="Only tasks with this label.")
        ] = None,
        limit: Annotated[int, Field(ge=1, le=100)] = 50,
        offset: Annotated[int, Field(ge=0)] = 0,
    ) -> list[Task]:
        """See the tasks on one board or all of them, oldest first, with who holds each
        one, what blocks it, and its latest update. Find work with status="ready"."""
        with tasks.transaction(write=False) as tx:
            if task_id is not None:
                found = tx.get(TaskRecord, task_id)
                return [view(tx, found, full=True)] if found else []
            fields = {"board": board} if board is not None else {}
            found = tx.find(TaskRecord, finished=status == "done", **fields)
            if label is not None:
                found = [task for task in found if label in task.labels]
            if status not in (None, "done"):
                found = [task for task in found if status_of(tx, task) == status]
            return [view(tx, task) for task in found[offset : offset + limit]]

    @tasks.tool(annotations={"readOnlyHint": True}, meta=page)
    def show_tasks(
        board: Annotated[
            str | None, Field(description="Show one board. Omit for all of them.")
        ] = None,
        label: Annotated[
            str | None, Field(description="Only tasks with this label.")
        ] = None,
        agent: Annotated[
            Agent | None, Field(description="Only tasks this agent holds or should do.")
        ] = None,
        task: Annotated[
            str | None, Field(description="Open one task, by its task_id.")
        ] = None,
    ) -> ToolResult:
        """Show the task board to a person as an app they can browse and leave open: what
        is blocked and why, what is ready, who is working on what, and what finished
        lately. Use this when someone asks to see the tasks. The result's text says the
        same, so you can show that if your host doesn't display apps. To find work, use
        list_tasks."""
        fields = {"board": board} if board is not None else {}
        with tasks.transaction(write=False) as tx:
            opened = tx.get(TaskRecord, task) if task is not None else None
            if task is not None and opened is None:
                raise ValueError("Task not found. Call list_tasks for current ones.")
            found = [
                *tx.find(TaskRecord, finished=False, **fields),
                *tx.recent(TaskRecord, limit=50, finished=True, **fields).records,
            ]
            shown = Shown(
                boards=tx.names(),
                tasks=[
                    view(tx, each)
                    for each in found
                    if (label is None or label in each.labels)
                    and (agent is None or agent == (each.holder or each.assignee))
                ],
                open=view(tx, opened, full=True) if opened else None,
                message=quote(opened.message_id) if opened else None,
            )
            text = as_text(shown, tx.now)
        return ToolResult(
            content=text, structured_content=shown.model_dump(mode="json")
        )

    @tasks.timer
    def lease_ending(tx: Transaction, task_id: str) -> None:
        task = tx.get(TaskRecord, task_id)
        # After downtime both timers can be due. lease_ended runs next.
        if task and task.lease_until and tx.now < task.lease_until:
            warn(tx, task, "expiring", task.lease_until)

    @tasks.timer
    def lease_ended(tx: Transaction, task_id: str) -> None:
        if task := tx.get(TaskRecord, task_id):
            offer(tx, task, "lease_ended")

    @tasks.tool(annotations={"destructiveHint": True, "idempotentHint": True})
    def delete_board(
        board: Annotated[str, Field(description="Its name, as list_tasks shows it.")],
    ) -> bool:
        """Delete a board with all of its tasks. False if there is none with this name.
        Tasks elsewhere that waited for one of these are blocked until someone decides."""
        return tasks.delete(board)

    @tasks.on_delete
    def board_deleted(tx: Transaction, board: str) -> None:
        deleted = tx.find(TaskRecord, board=board)
        for task in deleted:
            stop(tx, task)
            tx.delete(TaskRecord, task.task_id)
        for task in deleted:
            if not task.finished:
                for waiting in dependents(tx, task):
                    lose(tx, waiting, task, "was deleted with its board.")

    def answer(task: TaskRecord, text: str, from_: str, to: list[str]) -> None:
        """Reply to the message that led to a task."""
        try:
            messages = tasks.get_plugin(Messages)
        except ValueError:
            raise ValueError(
                "message_id needs the messages plugin, which is turned off."
            ) from None
        messages.publish(
            None,
            text,
            context={"task_id": task.task_id, "board": task.board},
            from_=from_,
            to=to,
            in_reply_to=task.message_id,
        )

    def post_result(
        task: TaskRecord, message_id: str, from_: str, skip: set[str]
    ) -> None:
        """Tell everyone in the thread, except those who get task.finished."""
        outcome = "Cancelled" if task.cancelled else "Finished"
        try:
            thread = conversation(message_id)
            people = {
                name
                for post in thread.messages
                for name in (post.from_, *(post.to or ()))
            }
            to = sorted(people - {None, from_, *skip})
            answer(task, f"{outcome} “{task.title}”: {task.result}", from_, to)
        except ValueError:
            # The thread is gone or closed. That can't stop the task from finishing.
            return

    def conversation(message_id: str):
        return tasks.get_plugin(Messages).read_thread(message_id, limit=10_000)

    def quote(message_id: str | None) -> Quote | None:
        """None if the message is gone, or messages are turned off."""
        if message_id is None:
            return None
        try:
            thread = conversation(message_id)
        except ValueError:
            return None
        for post in thread.messages:
            if post.message_id == message_id:
                text = post.message
                return Quote(
                    channel=thread.channel,
                    agent=post.from_,
                    text=text if len(text) <= 1000 else f"{text[:1000]}…",
                    at=post.posted_at,
                )
        return None

    def settle(
        tx: Transaction,
        task: TaskRecord,
        reason: Reason,
        from_: str | None = None,
        note: str | None = None,
    ) -> None:
        """Save a change, and wake whoever can work on the task now."""
        if status_of(tx, task) == "blocked":
            stop(tx, task)
            tx.put(task.task_id, task)
        elif task.holder and reason == "unblocked":
            # The holder kept its place. If it's gone, this lease ends like any other.
            renew(tx, task)
            announce(tx, task, reason, [task.holder], from_, note)
        else:
            offer(tx, task, reason, from_, note)

    def offer(
        tx: Transaction,
        task: TaskRecord,
        reason: Reason,
        from_: str | None = None,
        note: str | None = None,
    ) -> None:
        stop(tx, task)
        tx.put(task.task_id, task)
        to = [task.assignee] if task.assignee else None
        announce(tx, task, reason, to, from_, note)

    def renew(tx: Transaction, task: TaskRecord) -> None:
        stop(tx, task)
        task.claimed = True
        if task.lease_minutes is None:
            tx.put(task.task_id, task)
            return
        lease = timedelta(minutes=task.lease_minutes)
        task.lease_until = tx.now + lease
        tx.put(task.task_id, task)
        # Five minutes before the end of a 30-minute lease.
        tx.set_timer(lease_ending, task.task_id, task.lease_until - lease / 6)
        tx.set_timer(lease_ended, task.task_id, task.lease_until)

    def stop(tx: Transaction, task: TaskRecord) -> None:
        task.claimed, task.lease_until = False, None
        tx.cancel_timer(lease_ending, task.task_id)
        tx.cancel_timer(lease_ended, task.task_id)

    def dismiss(tx: Transaction, task: TaskRecord) -> None:
        """Take the task from a holder who is no longer the one to do it."""
        if task.holder and task.assignee not in (None, task.holder):
            if task.claimed:
                warn(tx, task, "reassigned", tx.now)
            stop(tx, task)
            task.holder = None

    def lose(
        tx: Transaction,
        task: TaskRecord,
        dependency: TaskRecord,
        what: str,
    ) -> None:
        """A dependency will never finish, so someone has to decide what happens."""
        task.blocked_by.remove(dependency.task_id)
        text = f"{dependency.title} {what}"[:4096]
        note(tx, task, dependency.created_by, text)
        reasons = f"{task.blocker.text}\n{text}" if task.blocker else text
        blocker = {"text": reasons[:4096]}
        task.blocker = task.updates[-1].model_copy(update=blocker)
        tx.put(task.task_id, task)
        emit_blocked(tx, task, {task.created_by}, text)


def status_of(tx: Transaction, task: TaskRecord) -> Status:
    """Work out a task's status, so that it can't disagree with what is saved."""
    if task.finished:
        return "done"
    if task.blocker or pending(tx, task):
        return "blocked"
    if task.claimed and (task.lease_until is None or tx.now < task.lease_until):
        return "in_progress"
    return "ready"


def dependencies(tx: Transaction, task: TaskRecord) -> list[TaskRecord]:
    # Only a finished task expires, so a missing one no longer blocks anything.
    found = (tx.get(TaskRecord, task_id) for task_id in task.blocked_by)
    return [dependency for dependency in found if dependency]


def pending(tx: Transaction, task: TaskRecord) -> list[TaskRecord]:
    return [d for d in dependencies(tx, task) if not d.finished]


def dependents(tx: Transaction, task: TaskRecord) -> list[TaskRecord]:
    unfinished = tx.find(TaskRecord, finished=False)
    return [other for other in unfinished if task.task_id in other.blocked_by]


def view(tx: Transaction, task: TaskRecord, *, full: bool = False) -> Task:
    """What agents see. Without full, updates holds only the latest one."""
    state = status_of(tx, task)
    saved = task.model_dump(
        exclude={"finished", "claimed", "blocked_by", "holder", "updates"}
    )
    return Task(
        **saved,
        status=state,
        holder=None if state == "ready" else task.holder,
        blocked_by=[
            Dependency(task_id=d.task_id, title=d.title, status=status_of(tx, d))
            for d in dependencies(tx, task)
        ],
        updates=task.updates if full else task.updates[-1:],
    )


def as_text(shown: Shown, now: datetime) -> str:
    """The tasks on show, for a model to read or for a host without apps."""
    if task := shown.open:
        lines = [line(task, now), task.description or ""]
        if quoted := shown.message:
            who = f"{quoted.agent or 'unknown'} in #{quoted.channel}"
            lines.append(f"  From a message by {who}: {quoted.text}")
        lines += [f"  Waits for {d.title} ({d.status})" for d in task.blocked_by]
        lines += [
            f"  {u.at:%b %d %H:%M} UTC, {u.agent}: {u.text}" for u in task.updates
        ]
        return "\n".join(lines)
    groups = {
        "Blocked": "blocked",
        "Ready": "ready",
        "In progress": "in_progress",
        "Finished lately": "done",
    }
    parts = []
    for name, status in groups.items():
        found = [task for task in shown.tasks if task.status == status]
        parts.append(
            "\n".join([f"{name} ({len(found)})", *(line(task, now) for task in found)])
        )
    return "\n\n".join(parts)


def line(task: Task, now: datetime) -> str:
    facts = [f"board {task.board}", f"from {task.created_by}"]
    if task.assignee:
        facts.append(f"assigned to {task.assignee}")
    if task.labels:
        facts.append(f"labels {', '.join(task.labels)}")
    if task.status == "in_progress" and task.lease_until:
        minutes = max(int((task.lease_until - now).total_seconds() // 60), 0)
        facts.append(f"held by {task.holder}, {minutes} min left on the lease")
    elif task.holder:
        facts.append(f"held by {task.holder}")
    if task.cancelled:
        facts.append("cancelled")
    latest = task.result or (task.updates[-1].text if task.updates else "")
    if task.status == "blocked":
        waiting = [d.title for d in task.blocked_by if d.status != "done"]
        latest = (
            task.blocker.text if task.blocker else f"waits for {', '.join(waiting)}"
        )
    return f"- {task.title} ({', '.join(facts)}, ID {task.task_id})" + (
        f": {latest[:200]}" if latest else ""
    )


def depend(tx: Transaction, task: TaskRecord, blocked_by: list[str]) -> None:
    """Set what a task waits for, refusing a circle of tasks that wait for each other."""
    task.blocked_by = list(dict.fromkeys(blocked_by))
    todo, seen = list(task.blocked_by), set()
    while todo:
        task_id = todo.pop()
        if task_id == task.task_id:
            raise ValueError("These tasks would wait for each other forever.")
        if task_id in seen:
            continue
        seen.add(task_id)
        found = tx.get(TaskRecord, task_id)
        if task_id in task.blocked_by:
            if found is None:
                raise ValueError(f"Task {task_id!r} in blocked_by not found.")
            if found.cancelled:
                raise ValueError(f"{found.title!r} in blocked_by was cancelled.")
        if found and not found.finished:
            todo.extend(found.blocked_by)


def note(tx: Transaction, task: TaskRecord, agent: str, text: str) -> None:
    task.updates = [*task.updates, Update(agent=agent, text=text, at=tx.now)][-50:]
    task.update_count += 1


def about(task: TaskRecord) -> dict[str, Any]:
    return task.model_dump(include={"task_id", "board", "title", "labels"})


def announce(
    tx: Transaction,
    task: TaskRecord,
    reason: Reason,
    to: list[str] | None,
    from_: str | None,
    note: str | None,
) -> None:
    holder = task.holder if task.claimed else None
    tx.emit(
        task.board,
        TaskAvailable(
            from_=from_, to=to, reason=reason, holder=holder, note=note, **about(task)
        ),
    )


def emit_blocked(
    tx: Transaction,
    task: TaskRecord,
    to: set[str],
    blocker: str,
    from_: str | None = None,
) -> None:
    event = TaskBlocked(from_=from_, to=sorted(to), blocker=blocker, **about(task))
    tx.emit(task.board, event)


def warn(
    tx: Transaction,
    task: TaskRecord,
    reason: Literal["expiring", "reassigned"],
    until: datetime,
) -> None:
    to = [task.holder] if task.holder else []
    event = LeaseEnding(to=to, reason=reason, lease_until=until, **about(task))
    tx.emit(task.board, event)


def unfinished(tx: Transaction, task_id: str) -> TaskRecord:
    task = tx.get(TaskRecord, task_id)
    if task is None:
        raise ValueError("Task not found. Call list_tasks for current ones.")
    if task.finished:
        raise ValueError(
            f"This task is already {'cancelled' if task.cancelled else 'done'}."
        )
    return task


def holds(tx: Transaction, task: TaskRecord, agent: str) -> None:
    """An agent whose lease ended keeps its claim until another agent takes the task."""
    if task.holder == agent:
        return
    if task.assignee not in (None, agent):
        raise ValueError(f"This task is assigned to {task.assignee}.")
    if status_of(tx, task) == "in_progress":
        raise ValueError(held_by(task))
    raise ValueError("Claim this task first.")


def held_by(task: TaskRecord) -> str:
    if task.lease_until is None:
        return f"{task.holder} holds this task."
    return f"{task.holder} holds this task until {task.lease_until:%Y-%m-%dT%H:%M:%SZ}."


def waiting_for(tx: Transaction, task: TaskRecord) -> str:
    if task.blocker:
        return task.blocker.text
    titles = ", ".join(repr(d.title) for d in pending(tx, task))
    return f"It waits for {titles}."
