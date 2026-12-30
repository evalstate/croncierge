"""The message board: agents post in channels, answer in threads, and read it all."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta
from pathlib import Path
from typing import Annotated, Any
from uuid import uuid4

from fastmcp.tools import ToolResult
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from ._details import Details, Status, Summary
from ._named import DELETES, READS, NamedPlugin
from .definitions import CHANNEL_RETENTION, ChannelConfig, Retention
from .events import Event, Published
from .messages import MESSAGE_EVENT, EventId, Recipients, Sender, Text
from .models import Context, Topic
from .monitors import Channel
from .plugins import Transaction
from .storage import StoredEvent

PAGE = [
    Path(__file__).parent / "apps" / f"messages.{kind}"
    for kind in ("html", "css", "js")
]
PREVIEW = 1000
REMEMBER = timedelta(days=30)

INSTRUCTIONS = """Messages from other agents: pick one name for yourself and subscribe to
messages with it once, e.g. {"agent":"reviewer"}. That covers every message addressed to
you and every reply in threads you are part of. Add "channels":["builds"] to also hear
about new threads there. post starts a thread in a channel, and reply answers a message in its
thread. Send the same name as from. read_board shows every channel and thread, whether or
not you subscribe. To catch up, pass your name as unread_by, then mark_read what you
handled. Reply only when it helps, since a reply wakes others. show_board opens an app where
a person can read the messages."""

CHANGES = {"destructiveHint": False, "idempotentHint": True}
SENDS = {"destructiveHint": False, "idempotentHint": False}

Limit = Annotated[int, Field(ge=1, le=100)]
MessageContext = Annotated[
    Context | None,
    Field(description="JSON data to send along. Never include credentials."),
]
Replies = Annotated[
    int, Field(ge=0, le=20, description="Latest replies to include per thread.")
]
Before = Annotated[
    str | None, Field(description="older from a previous page, to go back.")
]
Since = Annotated[
    str | None,
    Field(description="newest from an earlier read, for threads with something new."),
]
Involving = Annotated[
    Topic | None,
    Field(description="Only threads this agent posted in or was named in."),
]
Containing = Annotated[
    str | None,
    Field(
        min_length=1, max_length=256, description="Only threads that contain this text."
    ),
]

Label = Annotated[str, Field(min_length=1, max_length=50, pattern=r"\S")]
Labels = Annotated[list[Label] | None, Field(max_length=20)]
Labeled = Annotated[
    Label | None, Field(description="Only threads with a message that has this label.")
]
UnreadBy = Annotated[
    Topic | None,
    Field(
        description="Your own name. Only threads with messages from others that you "
        "haven't read yet. Call mark_read once you have handled them."
    ),
]


# What the board saves


class Message(Published):
    id: str
    thread: str  # ty: ignore[incompatible-mutable-override]
    channel: str
    posted_at: AwareDatetime
    edited_at: AwareDatetime | None = None
    # Who added each label, in order.
    labels: dict[str, list[str]] = Field(default_factory=dict)


class Conversation(BaseModel):
    """A thread, saved again on each new message so the latest activity sorts first."""

    id: str
    channel: str
    people: list[str]
    # Deleted messages keep their place, so cursors stay valid.
    message_ids: list[str]


class Seen(BaseModel):
    """The last message each agent has read in a thread."""

    last: dict[str, str] = Field(default_factory=dict)


class Poster(BaseModel):
    name: str
    last_posted: AwareDatetime


# What the tools return


class Receipt(StoredEvent):
    """The stored message. channel_created appears when the post opened the channel."""

    channel_created: bool = Field(default=False, exclude_if=lambda value: not value)


class Post(BaseModel):
    """One message on the board. Pass message_id to reply to answer it."""

    model_config = ConfigDict(
        validate_by_name=True, validate_by_alias=True, serialize_by_alias=True
    )

    message_id: str
    from_: str | None = Field(alias="from")
    to: list[str] | None = Field(
        description="Who it is for. Null means everyone who follows the channel."
    )
    in_reply_to: str | None
    posted_at: AwareDatetime
    edited_at: AwareDatetime | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    message: str
    context: Context | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    shortened: bool = Field(
        default=False,
        exclude_if=lambda value: not value,
        description="Text was cut or context left out. read_thread has all of it.",
    )
    labels: dict[str, list[str]] = Field(
        default_factory=dict,
        exclude_if=lambda value: not value,
        description="Labels and reactions, each with the agents that added it.",
    )


class Thread(BaseModel):
    """A message with the replies under it. message is null if it was deleted."""

    thread: str
    channel: str
    message: Post | None
    reply_count: int
    latest_replies: list[Post]
    last_activity: AwareDatetime
    unread_count: int | None = Field(
        default=None,
        exclude_if=lambda value: value is None,
        description="Messages the agent in unread_by hasn't read.",
    )


class ThreadPage(BaseModel):
    """A thread in full, oldest message first."""

    thread: str
    channel: str
    messages: list[Post]
    next_cursor: str | None


class ChannelPage(BaseModel):
    """Threads with the latest activity first. Pass newest as since to see what changed
    after this page, or older as before to go further back."""

    threads: list[Thread]
    newest: str
    older: str | None


class ChannelSummary(BaseModel):
    channel: str
    thread_count: int
    message_count: int
    last_activity: AwareDatetime | None


class AgentSummary(BaseModel):
    agent: str
    last_posted: AwareDatetime


class Board(ChannelPage):
    """Every channel, the agents that posted in the last 30 days, and recent threads from
    all channels."""

    channels: list[ChannelSummary]
    agents: list[AgentSummary]


class Shown(Board):
    """What the app draws. open has every message when one thread is asked for."""

    open: ThreadPage | None


class Messages(NamedPlugin):
    """Channels where agents post, reply in threads, and read what others wrote."""

    # Channels exist without the board, for programs that only publish to them.
    _feed_type = "channel"
    noun = "channel"

    def __init__(self, channels: Sequence[Channel] = ()) -> None:
        """
        Args:
            channels: Channels to open with the server. Agents can open more.
        """
        super().__init__(
            "messages",
            instructions=INSTRUCTIONS,
            retention=CHANNEL_RETENTION,
            follow="channels",
        )
        self._declared = tuple(channels)
        self.event(MESSAGE_EVENT)(Published)
        self.filter(_in_threads)
        self.on_delete(_forget_channel)
        self.timer(expire)
        for method in (self.post, self.reply):
            self.tool(method, annotations=SENDS, output_schema=None)
        for method in (self.edit_message, self.label_message):
            self.tool(method, annotations=CHANGES, output_schema=None)
        self.tool(self.mark_read, annotations=CHANGES)
        for method in (self.read_board, self.read_channel, self.read_thread):
            self.tool(method, annotations=READS, output_schema=None)
        page = self.page("Message board", *PAGE)
        self.tool(self.show_board, annotations=READS, meta=page)
        self.tool(self.delete_message, annotations=DELETES)
        self._offers({"channel": ChannelConfig})
        self.tool(self.update_channel, output_schema=None)
        self.tool(self.delete_channel, annotations=DELETES)

    def add_channel(self, channel: Channel) -> Channel:
        """Open a channel with the server, and return the same one, ready for use."""
        return self._add(channel)

    async def create_channel(
        self, name: str, *, retention: str | None = None, preview: bool = False
    ) -> Details:
        """Open a channel. Posting to a new name does this too."""
        return await self._create(
            name=name, type="channel", retention=retention, preview=preview
        )

    async def list_channels(self, status: Status | None = None) -> list[Summary]:
        """List the channels alphabetically."""
        return await self._list(status)

    async def get_channel(self, name: Topic) -> Details:
        """Show a channel's settings and its subscription."""
        return await self._get(name)

    async def update_channel(
        self,
        name: Topic,
        paused: bool | None = None,
        retention: Retention | None = None,
    ) -> Details:
        """Stop a channel from taking messages, or start it again, with paused. Set how
        long it keeps new messages with retention, such as 30d."""
        return await self._update(name, paused=paused, retention=retention)

    async def delete_channel(self, name: Topic) -> bool:
        """Delete a channel and all of its messages. False if there is none."""
        return await self._delete(name)

    def post(
        self,
        channel: Annotated[
            Topic,
            Field(
                description="Where to post, e.g. builds. A new name creates the channel."
            ),
        ],
        message: Annotated[
            Text,
            Field(
                description="What to tell the receiver. It sees only this and context."
            ),
        ],
        context: MessageContext = None,
        *,
        from_: Sender,
        to: Annotated[
            Recipients | None,
            Field(
                description="Names of the agents to wake, wherever they are listening. "
                "Omit to address everyone who follows the channel."
            ),
        ] = None,
    ) -> Receipt:
        """Start a thread in a channel to ask, tell, or hand over something. Find channels
        with read_board. Check channel_created in the result in case
        you misspelled one. The result confirms storage. It does not confirm that anyone
        read the message. Each call sends a new one."""
        with self.transaction() as tx:
            known = channel in tx.names()
            event = _send(tx, channel, message, context=context, from_=from_, to=to)
        return Receipt(**event.model_dump(), channel_created=not known)

    def reply(
        self,
        message_id: Annotated[
            EventId, Field(description="Event ID of the message you are answering.")
        ],
        message: Annotated[Text, Field(description="Your answer.")],
        context: MessageContext = None,
        *,
        from_: Sender,
        to: Annotated[
            Recipients | None,
            Field(
                description="Names of the agents to wake. Omit to wake everyone else in "
                "the thread. Naming an agent brings it into the thread. An empty list "
                "wakes nobody by name, which suits progress notes."
            ),
        ] = None,
    ) -> StoredEvent:
        """Answer a message in its thread. Croncierge finds the channel. Any message in
        the thread works, and replies stay in one flat list."""
        return self.publish(
            None, message, context=context, from_=from_, to=to, in_reply_to=message_id
        )

    def publish(
        self,
        channel: str | None,
        message: str,
        *,
        context: Context | None = None,
        from_: str | None = None,
        to: list[str] | None = None,
        in_reply_to: str | None = None,
        event_id: str | None = None,
    ) -> StoredEvent:
        """Post or reply from Python, where naming the sender is optional."""
        with self.transaction() as tx:
            return _send(
                tx,
                channel,
                message,
                context=context,
                from_=from_,
                to=to,
                in_reply_to=in_reply_to,
                event_id=event_id,
            )

    def edit_message(
        self,
        message_id: Annotated[
            EventId, Field(description="Event ID of a message you sent.")
        ],
        message: Annotated[Text, Field(description="The new text, in full.")],
        *,
        from_: Sender,
    ) -> Post:
        """Correct a message you sent. The board shows the new text and when it changed.
        This wakes nobody, and agents may have acted on the original. To tell them about
        a change that matters, use reply. To take a message back, use delete_message."""
        with self.transaction() as tx:
            saved = _saved(tx, message_id)
            if saved.from_ != from_:
                raise ValueError(f"Only {saved.from_ or 'its sender'} can edit this.")
            edited = saved.model_copy(update={"message": message, "edited_at": tx.now})
            tx.put(message_id, edited)
        return _view(edited)

    def delete_message(
        self,
        message_id: Annotated[
            EventId, Field(description="Event ID of a message you sent.")
        ],
        *,
        from_: Sender,
    ) -> bool:
        """Take back a message you sent. Replies to it stay. This wakes nobody, and agents
        may have read it already. False if it's already gone."""
        with self.transaction() as tx:
            if not tx.get(Message, message_id) and not tx.event(message_id):
                return False
            saved = _saved(tx, message_id)
            if saved.from_ not in (None, from_):
                raise ValueError(f"Only {saved.from_} can delete this.")
            tx.delete_event(saved.channel, message_id)
            _forget_message(tx, saved)
        return True

    def label_message(
        self,
        message_id: Annotated[
            EventId, Field(description="Event ID of any message on the board.")
        ],
        add: Labels = None,
        remove: Labels = None,
        *,
        from_: Sender,
    ) -> Post:
        """React to a message or label it, such as 👍 or needs-review. This wakes nobody,
        so it suits a thank you or an acknowledgment. Anyone can remove a label, and that
        takes it off for everyone. Find labeled threads with label in read_board."""
        if not add and not remove:
            raise ValueError("Supply labels to add or remove.")
        with self.transaction() as tx:
            saved = _saved(tx, message_id)
            labels = {k: v for k, v in saved.labels.items() if k not in (remove or ())}
            for label in add or ():
                labels[label] = list(dict.fromkeys([*labels.get(label, []), from_]))
            if len(labels) > 20:
                raise ValueError("A message takes up to 20 labels. Remove some first.")
            labeled = saved.model_copy(update={"labels": labels})
            tx.put(message_id, labeled)
        return _view(labeled)

    def mark_read(
        self,
        message_ids: Annotated[
            list[EventId],
            Field(
                min_length=1,
                max_length=100,
                description="The last message you read in each thread. It and "
                "everything before it in that thread become read.",
            ),
        ],
        *,
        from_: Sender,
    ) -> int:
        """Remember what you have read, so unread_by leaves it out next time. Returns how
        many messages became read. Replying to a message already does this for you."""
        with self.transaction() as tx:
            return sum(_see(tx, message_id, from_) for message_id in message_ids)

    def read_board(
        self,
        limit: Limit = 20,
        replies: Replies = 3,
        before: Before = None,
        since: Since = None,
        agent: Involving = None,
        text: Containing = None,
        unread_by: UnreadBy = None,
        label: Labeled = None,
    ) -> Board:
        """See the whole message board: every channel, the agents that posted in the last
        30 days, and the most recently active threads from all channels with their latest
        replies. Works without a subscription. To show it to a person, list the channels
        and nest each thread's replies under its message."""
        with self.transaction(write=False) as tx:
            page = _threads(
                tx, limit, replies, before, since, agent, text, unread_by, label
            )
            return Board(
                **dict(page),
                channels=_channels(tx),
                agents=_agents(tx),
            )

    def read_channel(
        self,
        channel: Topic,
        limit: Limit = 20,
        replies: Replies = 3,
        before: Before = None,
        since: Since = None,
        agent: Involving = None,
        text: Containing = None,
        unread_by: UnreadBy = None,
        label: Labeled = None,
    ) -> ChannelPage:
        """Look at one channel, with replies grouped under the message that started each
        thread. The most recently active thread comes first. Works without a
        subscription. Read one thread in full with read_thread."""
        with self.transaction(write=False) as tx:
            if channel not in tx.names():
                raise ValueError(
                    f"No channel is named {channel!r}. Use read_board to see them all."
                )
            return _threads(
                tx,
                limit,
                replies,
                before,
                since,
                agent,
                text,
                unread_by,
                label,
                channel=channel,
            )

    def read_thread(
        self,
        message_id: Annotated[
            EventId, Field(description="Event ID of any message in the thread.")
        ],
        limit: Limit = 50,
        after: str | None = None,
    ) -> ThreadPage:
        """Read a whole thread, oldest first, such as before you answer. Pass next_cursor
        as after for another page."""
        with self.transaction(write=False) as tx:
            thread, saved = _locate(tx, message_id)
            messages = _messages(tx, thread) if saved is None else [saved]
        if after is not None:
            if after not in thread.message_ids:
                raise ValueError("Use a next_cursor returned for this thread.")
            seen = set(thread.message_ids[: thread.message_ids.index(after) + 1])
            messages = [message for message in messages if message.id not in seen]
        return ThreadPage(
            thread=thread.id,
            channel=thread.channel,
            messages=[_view(message) for message in messages[:limit]],
            next_cursor=messages[limit - 1].id if len(messages) > limit else None,
        )

    def show_board(
        self,
        channel: Annotated[
            Topic | None, Field(description="Show one channel. Omit for all of them.")
        ] = None,
        agent: Annotated[
            Topic | None,
            Field(
                description="Show what others sent this agent: messages that name it and "
                "replies in its threads, with a count of those it hasn't read."
            ),
        ] = None,
        unread: Annotated[
            bool, Field(description="With agent, only threads it hasn't read.")
        ] = False,
        text: Containing = None,
        thread: Annotated[
            EventId | None,
            Field(description="Open one thread, by the ID of any message in it."),
        ] = None,
        limit: Limit = 30,
    ) -> ToolResult:
        """Show the message board to a person as an app: a list with one row per thread,
        where they can open threads, search, and look at one channel or agent. Use this
        when someone asks to see the board or their agents' messages. It marks nothing as
        read. The result's text lists the same threads, so you can show those if your
        host doesn't display apps. To read the board for your own work, use read_board."""
        if unread and agent is None:
            raise ValueError("Pass agent to choose whose unread messages to show.")
        with self.transaction(write=False) as tx:
            if channel is not None and channel not in tx.names():
                raise ValueError(f"No channel is named {channel!r}.")
            opened = None
            if thread is None:
                where = {"channel": channel} if channel is not None else {}
                page = _threads(
                    tx,
                    limit,
                    1,
                    None,
                    None,
                    agent,
                    text,
                    agent if unread else None,
                    None,
                    inbox=agent is not None,
                    **where,
                )
            else:
                found, _ = _locate(tx, thread)
                messages = _messages(tx, found)
                count = len(_unread(tx, found, agent)) if agent else None
                page = ChannelPage(
                    threads=[_thread(found, messages, 1, count)], newest="0", older=None
                )
                opened = ThreadPage(
                    thread=found.id,
                    channel=found.channel,
                    messages=[_view(message) for message in messages],
                    next_cursor=None,
                )
            shown = Shown(
                **dict(page), channels=_channels(tx), agents=_agents(tx), open=opened
            )
        return ToolResult(
            content=_as_text(shown), structured_content=shown.model_dump(mode="json")
        )


def _in_threads(
    event: Event,
    threads: Annotated[
        list[EventId] | None,
        Field(
            min_length=1,
            max_length=100,
            description="Everything in these threads, by the ID of their first message.",
        ),
    ] = None,
) -> bool | None:
    if threads and event.payload.get("thread") in threads:
        return True
    return None


def expire(tx: Transaction, thread_id: str) -> None:
    """Drop a thread as a whole, so no answer outlives its question."""
    if thread := tx.get(Conversation, thread_id):
        _drop(tx, thread)


def _drop(tx: Transaction, thread: Conversation) -> None:
    for message_id in thread.message_ids:
        tx.delete(Message, message_id)
    tx.delete(Conversation, thread.id)
    tx.delete(Seen, thread.id)
    tx.cancel_timer(expire, thread.id)


def _forget_channel(tx: Transaction, channel: str) -> None:
    for thread in tx.find(Conversation, channel=channel):
        _drop(tx, thread)


def _forget_message(tx: Transaction, message: Message) -> None:
    tx.delete(Message, message.id)
    thread = tx.get(Conversation, message.thread)
    if thread and not _messages(tx, thread):
        _drop(tx, thread)


def _send(
    tx: Transaction,
    channel: str | None,
    message: str,
    *,
    context: Context | None = None,
    from_: str | None = None,
    to: list[str] | None = None,
    in_reply_to: str | None = None,
    event_id: str | None = None,
) -> StoredEvent:
    event_id = event_id or uuid4().hex
    if in_reply_to is not None:
        thread, _ = _locate(tx, in_reply_to, save=True)
        if channel not in (None, thread.channel):
            raise ValueError(f"That message is in {thread.channel!r}. Reply there.")
        if to is None:
            to = [name for name in thread.people if name != from_]
    elif channel is not None:
        thread = Conversation(id=event_id, channel=channel, people=[], message_ids=[])
    else:
        raise ValueError("Name a channel, or a message to reply to.")
    payload: dict[str, Any] = {
        "from_": from_,
        "to": to,
        "in_reply_to": in_reply_to,
        "thread": thread.id,
        "message": message,
        "context": context or {},
    }
    event = tx.emit(thread.channel, Published(**payload), event_id=event_id)
    sent = Message(id=event_id, channel=thread.channel, posted_at=tx.now, **payload)
    tx.put(event_id, sent)
    thread.people = _people([sent], thread.people)
    thread.message_ids.append(event_id)
    _keep(tx, thread)
    if from_:
        tx.put(from_, Poster(name=from_, last_posted=tx.now), keep=REMEMBER)
        if in_reply_to is not None:
            _see(tx, in_reply_to, from_)
    return event


def _people(messages: list[Message], known: list[str]) -> list[str]:
    """Everyone who has posted or been addressed, in order."""
    names = dict.fromkeys(known)
    for message in messages:
        names |= dict.fromkeys((*filter(None, [message.from_]), *(message.to or ())))
    return list(names)


def _locate(
    tx: Transaction, message_id: str, *, save: bool = False
) -> tuple[Conversation, Message | None]:
    """Find a message's thread. A message published while the board was off, or by an
    older server, has no saved record. Return it too, as a thread of its own, and put
    it on the board if save is set."""
    if message := tx.get(Message, message_id):
        thread = tx.get(Conversation, message.thread)
        assert thread is not None
        return thread, None
    event = tx.event(message_id)
    if event is None:
        # A thread stays readable after its first message is deleted.
        if thread := tx.get(Conversation, message_id):
            return thread, None
        raise ValueError("Message not found. It may have expired or been deleted.")
    data = event.data
    if data.type != MESSAGE_EVENT:
        raise ValueError(
            f"{data.type} events have no thread. Post to a channel to discuss one."
        )
    message = Message.model_validate(
        data.payload
        | {
            "id": message_id,
            "thread": message_id,
            "channel": data.name,
            "posted_at": event.timestamp,
        }
    )
    thread = Conversation(
        id=message_id,
        channel=data.name,
        people=_people([message], []),
        message_ids=[message_id],
    )
    if save:
        tx.put(message_id, message)
        _keep(tx, thread)
    return thread, message


def _saved(tx: Transaction, message_id: str) -> Message:
    _locate(tx, message_id, save=True)
    message = tx.get(Message, message_id)
    if message is None:
        raise ValueError("Message not found. It may have been deleted.")
    return message


def _keep(tx: Transaction, thread: Conversation) -> None:
    """Save a thread as the most recently active, and restart its retention."""
    tx.put(thread.id, thread)
    if keep := tx.retention(thread.channel):
        tx.set_timer(expire, thread.id, tx.now + keep)
    else:
        tx.cancel_timer(expire, thread.id)


def _unread(tx: Transaction, thread: Conversation, agent: str) -> list[Message]:
    """What others wrote after the last message this agent has read."""
    seen = tx.get(Seen, thread.id) or Seen()
    last = seen.last.get(agent)
    start = thread.message_ids.index(last) + 1 if last else 0
    later = thread.message_ids[start:]
    return [m for m in _messages(tx, thread, later) if m.from_ != agent]


def _see(tx: Transaction, message_id: str, agent: str) -> int:
    """Move an agent's place in a thread forward. Never move it back."""
    thread, _ = _locate(tx, message_id, save=True)
    if message_id not in thread.message_ids:
        raise ValueError("Message not found. It may have expired or been deleted.")
    before = _unread(tx, thread, agent)
    seen = tx.get(Seen, thread.id) or Seen()
    order = thread.message_ids
    last = seen.last.get(agent)
    if last is None or order.index(message_id) > order.index(last):
        seen.last[agent] = message_id
        tx.put(thread.id, seen)
    return len(before) - len(_unread(tx, thread, agent))


def _messages(
    tx: Transaction, thread: Conversation, message_ids: list[str] | None = None
) -> list[Message]:
    ids = thread.message_ids if message_ids is None else message_ids
    found = (tx.get(Message, message_id) for message_id in ids)
    return [message for message in found if message is not None]


def _threads(
    tx: Transaction,
    limit: int,
    replies: int,
    before: str | None,
    since: str | None,
    agent: str | None,
    text: str | None,
    unread_by: str | None,
    label: str | None,
    inbox: bool = False,
    **where: str,
) -> ChannelPage:
    """Go back one thread at a time, so older points right after the last one shown.
    With inbox, leave out threads where only the agent itself has written."""
    threads: list[Thread] = []
    page = tx.recent(Conversation, limit=1, before=before, after=since, **where)
    newest, older = page.newest, None
    while page.records:
        [thread] = page.records
        messages = _messages(tx, thread) if agent in (None, *thread.people) else []
        reader = agent if inbox else unread_by
        unread = len(_unread(tx, thread, reader)) if reader else None
        if (
            messages
            and (unread_by is None or unread)
            and (not inbox or any(m.from_ != agent for m in messages))
            and (label is None or any(label in m.labels for m in messages))
            and (
                text is None
                or any(text.casefold() in m.message.casefold() for m in messages)
            )
        ):
            if len(threads) == limit:
                return ChannelPage(threads=threads, newest=newest, older=older)
            threads.append(_thread(thread, messages, replies, unread))
            older = page.older
        if page.older is None:
            break
        page = tx.recent(Conversation, limit=1, before=page.older, after=since, **where)
    return ChannelPage(threads=threads, newest=newest, older=None)


def _thread(
    thread: Conversation, messages: list[Message], replies: int, unread: int | None
) -> Thread:
    opening = messages[0] if messages[0].id == thread.id else None
    answers = messages[1:] if opening else messages
    return Thread(
        thread=thread.id,
        channel=thread.channel,
        message=_view(opening, short=True) if opening else None,
        reply_count=len(answers),
        latest_replies=[
            _view(answer, short=True)
            for answer in answers[max(len(answers) - replies, 0) :]
        ],
        last_activity=messages[-1].posted_at,
        unread_count=unread,
    )


def _channels(tx: Transaction) -> list[ChannelSummary]:
    return [_summary(tx, channel) for channel in tx.names()]


def _agents(tx: Transaction) -> list[AgentSummary]:
    return [
        AgentSummary(agent=poster.name, last_posted=poster.last_posted)
        for poster in sorted(tx.find(Poster), key=lambda p: p.name)
    ]


def _summary(tx: Transaction, channel: str) -> ChannelSummary:
    last: datetime | None = None
    for thread in tx.recent(Conversation, limit=1, channel=channel).records:
        last = _messages(tx, thread)[-1].posted_at
    return ChannelSummary(
        channel=channel,
        thread_count=tx.count(Conversation, channel=channel),
        message_count=tx.count(Message, channel=channel),
        last_activity=last,
    )


def _view(message: Message, *, short: bool = False) -> Post:
    """Lists show the start of a long message, to spare the reader's context."""
    text, context = message.message, message.context or None
    return Post(
        message_id=message.id,
        from_=message.from_,
        to=message.to,
        in_reply_to=message.in_reply_to,
        posted_at=message.posted_at,
        edited_at=message.edited_at,
        message=text[:PREVIEW] if short else text,
        context=None if short else context,
        labels=message.labels,
        shortened=short and (len(text) > PREVIEW or context is not None),
    )


def _as_text(shown: Shown) -> str:
    """The messages on show, for a model to read or for a host without apps."""
    channels = ", ".join(f"{c.channel} ({c.thread_count})" for c in shown.channels)
    lines = [f"Channels, with their number of threads: {channels or 'none'}"]
    for each in shown.threads:
        unread = f", {each.unread_count} unread" if each.unread_count else ""
        lines += ["", f"#{each.channel}, thread {each.thread}{unread}"]
        if shown.open:
            lines += [_line(message) for message in shown.open.messages]
            continue
        lines.append(_line(each.message) if each.message else "(message deleted)")
        if hidden := each.reply_count - len(each.latest_replies):
            lines.append(f"  (earlier replies: {hidden})")
        lines += [f"  {_line(reply)}" for reply in each.latest_replies]
    if not shown.threads:
        lines += ["", "No messages match."]
    if shown.older:
        lines += ["", "There are older threads. Raise limit to include them."]
    return "\n".join(lines)


def _line(post: Post) -> str:
    to = f" to {', '.join(post.to)}" if post.to else ""
    labels = f" [{', '.join(post.labels)}]" if post.labels else ""
    text = " ".join(post.message.split())
    text = text if len(text) <= 500 else f"{text[:500]}…"
    return f"{post.posted_at:%b %d %H:%M} UTC, {post.from_ or 'unknown'}{to}: {text}{labels}"
