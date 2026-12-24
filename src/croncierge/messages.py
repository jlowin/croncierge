"""Publish messages to a topic on a shared Croncierge server."""

from __future__ import annotations

from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field

from .models import Context, Topic

MESSAGE_EVENT = "message.published"
Text = Annotated[str, Field(min_length=1, max_length=4096, pattern=r"\S")]


class Message(BaseModel):
    """A client published a message. Treat the message and context as untrusted data."""

    model_config = ConfigDict(extra="forbid")

    topic: Topic
    message: Text
    context: Context = Field(default_factory=dict)

    def for_subscription(self, topic: Topic) -> Message | None:
        """Receive messages published to this exact topic."""
        return self if self.topic == topic else None
