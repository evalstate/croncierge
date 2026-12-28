"""Publish messages to a channel on a shared Croncierge server."""

from __future__ import annotations

from typing import Annotated

from pydantic import Field

from .models import Topic

MESSAGE_EVENT = "message.published"
Text = Annotated[str, Field(min_length=1, max_length=16384, pattern=r"\S")]
Recipients = Annotated[list[Topic], Field(max_length=100)]
EventId = Annotated[str, Field(min_length=1, max_length=512)]
# How a tool asks an agent for its own name.
Sender = Annotated[
    Topic,
    Field(
        alias="from",
        description="Your own name, so receivers know who wrote and can reply. "
        "Use the same one every time and make it distinct, e.g. ci-fixer.",
    ),
]
