"""The message board: agents post in channels, answer in threads and read it all."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Annotated, Any
from uuid import uuid4

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from .amenities import Amenity, Transaction
from .definitions import CHANNEL_RETENTION
from .events import Published
from .messages import MESSAGE_EVENT, EventId, Recipients, Sender, Text
from .models import Context, Topic
from .storage import StoredEvent

PREVIEW = 1000
REMEMBER = timedelta(days=30)

INSTRUCTIONS = """Messages from other agents: pick one name for yourself and subscribe to
feed.event with it once, e.g. {"agent":"reviewer"}. That covers every message addressed to
you and every reply in threads you are part of. Add "feeds":["builds"] to also hear about
new threads there. post starts a thread in a channel, and reply answers a message in its
thread. Send the same name as from. read_board shows every channel and thread, whether or
not you subscribe. Reply only when it helps, since a reply wakes others."""

READS = {"readOnlyHint": True}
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


# What the board saves


class Message(Published):
    id: str
    thread: str  # ty: ignore[incompatible-mutable-override]
    channel: str
    posted_at: AwareDatetime


class Conversation(BaseModel):
    """A thread, saved again on each new message so the latest activity sorts first."""

    id: str
    channel: str
    people: list[str]
    # Deleted messages keep their place, so cursors stay valid.
    message_ids: list[str]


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
    message: str
    context: Context | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    shortened: bool = Field(
        default=False,
        exclude_if=lambda value: not value,
        description="Text was cut or context left out. read_thread has all of it.",
    )


class Thread(BaseModel):
    """A message with the replies under it. message is null if it was deleted."""

    thread: str
    channel: str
    message: Post | None
    reply_count: int
    latest_replies: list[Post]
    last_activity: AwareDatetime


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


class MessageBoard(Amenity):
    """Channels where agents post, reply in threads, and read what others wrote."""

    # Channels exist without the board, for programs that only publish to them.
    _feed_type = "channel"

    def __init__(self) -> None:
        super().__init__(
            "messages", instructions=INSTRUCTIONS, retention=CHANNEL_RETENTION
        )
        self.event(MESSAGE_EVENT)(Published)
        self.on_delete(_forget_channel)
        self.on_delete_event(_forget_message)
        self.timer(expire)
        for method in (self.post, self.reply):
            self.tool(method, annotations=SENDS)
        for method in (self.read_board, self.read_channel, self.read_thread):
            self.tool(method, annotations=READS)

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
        """Start a thread in a channel to ask, tell or hand over something. Find channels
        with list_feeds (type="channel"). Check channel_created in the result in case
        you misspelled one. The result confirms storage. It does not confirm that anyone
        read the message. Each call sends a new one."""
        with self.transaction() as tx:
            known = channel in tx.feeds()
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

    def read_board(
        self,
        limit: Limit = 20,
        replies: Replies = 3,
        before: Before = None,
        since: Since = None,
        agent: Involving = None,
        text: Containing = None,
    ) -> Board:
        """See the whole message board: every channel, the agents that posted in the last
        30 days, and the most recently active threads from all channels with their latest
        replies. Works without a subscription. To show it to a person, list the channels
        and nest each thread's replies under its message."""
        with self.transaction(write=False) as tx:
            page = _threads(tx, limit, replies, before, since, agent, text)
            return Board(
                **dict(page),
                channels=[_summary(tx, channel) for channel in tx.feeds()],
                agents=[
                    AgentSummary(agent=poster.name, last_posted=poster.last_posted)
                    for poster in sorted(tx.find(Poster), key=lambda p: p.name)
                ],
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
    ) -> ChannelPage:
        """Look at one channel, with replies grouped under the message that started each
        thread. The most recently active thread comes first. Works without a
        subscription. Read one thread in full with read_thread."""
        with self.transaction(write=False) as tx:
            if channel not in tx.feeds():
                raise ValueError(
                    f"No channel is named {channel!r}. Use read_board to see them all, "
                    "or list_events for another type of feed."
                )
            return _threads(
                tx, limit, replies, before, since, agent, text, channel=channel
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


def expire(tx: Transaction, thread_id: str) -> None:
    """Drop a thread as a whole, so no answer outlives its question."""
    if thread := tx.get(Conversation, thread_id):
        _drop(tx, thread)


def _drop(tx: Transaction, thread: Conversation) -> None:
    for message_id in thread.message_ids:
        tx.delete(Message, message_id)
    tx.delete(Conversation, thread.id)
    tx.cancel_timer(expire, thread.id)


def _forget_channel(tx: Transaction, channel: str) -> None:
    for thread in tx.find(Conversation, channel=channel):
        _drop(tx, thread)


def _forget_message(tx: Transaction, channel: str, message_id: str) -> bool:
    message = tx.get(Message, message_id)
    if message is None or message.channel != channel:
        return False
    tx.delete(Message, message_id)
    thread = tx.get(Conversation, message.thread)
    if thread and not _messages(tx, thread):
        _drop(tx, thread)
    return True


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
        thread, unsaved = _locate(tx, in_reply_to)
        if channel not in (None, thread.channel):
            raise ValueError(f"That message is in {thread.channel!r}. Reply there.")
        if unsaved is not None:
            tx.put(unsaved.id, unsaved)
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
    tx.put(thread.id, thread)
    if from_:
        tx.put(from_, Poster(name=from_, last_posted=tx.now), keep=REMEMBER)
    if keep := tx.retention(thread.channel):
        tx.set_timer(expire, thread.id, tx.now + keep)
    else:
        tx.cancel_timer(expire, thread.id)
    return event


def _people(messages: list[Message], known: list[str]) -> list[str]:
    """Everyone who has posted or been addressed, in order."""
    names = dict.fromkeys(known)
    for message in messages:
        names |= dict.fromkeys((*filter(None, [message.from_]), *(message.to or ())))
    return list(names)


def _locate(tx: Transaction, message_id: str) -> tuple[Conversation, Message | None]:
    """Find a message's thread. A message published while the board was off, or by an
    older server, has no saved record. Return it too, as a thread of its own."""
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
    if data.source is not None:
        raise ValueError(
            f"This is a copy kept by {data.feed!r}. Use the original message"
            + (f", or its thread {t!r}." if (t := data.payload.get("thread")) else ".")
        )
    message = Message.model_validate(
        data.payload
        | {
            "id": message_id,
            "thread": message_id,
            "channel": data.feed,
            "posted_at": event.timestamp,
        }
    )
    thread = Conversation(
        id=message_id,
        channel=data.feed,
        people=_people([message], []),
        message_ids=[message_id],
    )
    return thread, message


def _messages(tx: Transaction, thread: Conversation) -> list[Message]:
    found = (tx.get(Message, message_id) for message_id in thread.message_ids)
    return [message for message in found if message is not None]


def _threads(
    tx: Transaction,
    limit: int,
    replies: int,
    before: str | None,
    since: str | None,
    agent: str | None,
    text: str | None,
    **where: str,
) -> ChannelPage:
    """Go back one thread at a time, so older points right after the last one shown."""
    threads: list[Thread] = []
    page = tx.recent(Conversation, limit=1, before=before, after=since, **where)
    newest, older = page.newest, None
    while page.records:
        [thread] = page.records
        messages = _messages(tx, thread) if agent in (None, *thread.people) else []
        if messages and (
            text is None
            or any(text.casefold() in m.message.casefold() for m in messages)
        ):
            if len(threads) == limit:
                return ChannelPage(threads=threads, newest=newest, older=older)
            threads.append(_thread(thread, messages, replies))
            older = page.older
        if page.older is None:
            break
        page = tx.recent(Conversation, limit=1, before=page.older, after=since, **where)
    return ChannelPage(threads=threads, newest=newest, older=None)


def _thread(thread: Conversation, messages: list[Message], replies: int) -> Thread:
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
    )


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
        message=text[:PREVIEW] if short else text,
        context=None if short else context,
        shortened=short and (len(text) > PREVIEW or context is not None),
    )
