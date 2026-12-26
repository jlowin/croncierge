"""The only information a Dagster code location needs to construct its graph."""

import re
from hashlib import sha256

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter

from .definitions import Definition
from .models import Topic


class Registration(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    name: Topic
    id: str
    revision: int = Field(ge=0)
    every: float = Field(gt=0)

    @classmethod
    def of(cls, feed: Definition, every: float) -> "Registration":
        return cls(name=feed.name, id=feed.id, revision=feed.revision, every=every)

    @property
    def job(self) -> str:
        # Two feeds may differ only in punctuation. Never reuse a retired job
        # name for a replacement feed or for a different revision.
        slug = re.sub("[^a-zA-Z0-9_]", "_", self.name)[:64]
        digest = sha256(self.model_dump_json().encode()).hexdigest()[:16]
        return f"feed_{slug}_{digest}"

    @property
    def cron(self) -> str | None:
        """Use UTC cron for exact divisors. */3 in day-of-month resets every month."""
        if self.every % 60:
            return None
        minutes = int(self.every // 60)
        if minutes == 1:
            return "* * * * *"
        if minutes < 60 and 60 % minutes == 0:
            return f"*/{minutes} * * * *"
        if minutes == 1440:
            return "0 0 * * *"
        if minutes % 60 == 0 and 1440 % minutes == 0:
            return f"0 */{minutes // 60} * * *"
        return None

    @property
    def trigger(self) -> str:
        return self.job + ("_schedule" if self.cron else "_sensor")


registry_schema = TypeAdapter(list[Registration])
