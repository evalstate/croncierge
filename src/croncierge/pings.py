"""Pings that reach whoever is listening now. Croncierge saves none of them."""

from typing import Annotated

from pydantic import BaseModel, Field

from .messages import Text
from .models import Context, Topic
from .plugins import Plugin


class Ping(BaseModel):
    """Someone sent a ping to a name you listen to. Nothing says who sent it."""

    text: Text
    data: Context


class Sent(BaseModel):
    event_id: str
    name: str
    listening: int = Field(
        description="Open streams and webhooks subscribed to this name right now. It "
        "leaves out clients that poll, and it doesn't say that anyone received the ping."
    )


INSTRUCTIONS = (
    "To reach an agent that is listening now, call send_ping. To be reached, subscribe "
    'to pings with a name that others know, e.g. {"pings":["fixer"]}. Use a ping '
    "when it doesn't need to last, and a message when it does."
)


class Pings(Plugin):
    """A direct line to agents that are listening."""

    _keeps_records = False

    def __init__(self) -> None:
        super().__init__(
            "pings", instructions=INSTRUCTIONS, retention=None, follow="pings"
        )
        self.event("ping.sent")(Ping)
        self.tool(self.send_ping, output_schema=None)

    async def send_ping(
        self,
        name: Annotated[
            Topic, Field(description="The name that the other agent listens to.")
        ],
        text: Text,
        data: Annotated[
            Context | None,
            Field(description="JSON to send along. Never include credentials."),
        ] = None,
    ) -> Sent:
        """Send a ping to every agent that listens to a name. Use a ping when it doesn't
        need to last, and a message when it does. A ping is never
        saved and has no sender, so put a name to answer in the text if you want one
        back. The result says how many are listening now."""
        event = await self.send(name, Ping(text=text, data=data or {}))
        return Sent(
            event_id=event.event_id, name=name, listening=await self.listening(event)
        )
