"""Named instances of feed types installed by a server operator."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Annotated, Any, Generic, TypeVar
from uuid import uuid4

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    TypeAdapter,
    field_validator,
    model_validator,
)

from .catalog import available_feeds, get_feed
from .feeds import Feed, MCPFeed
from .models import Context, Note, Schedule, Topic

Producer = Feed | MCPFeed
Settings = TypeVar("Settings", bound=BaseModel)
Retention = Annotated[str, Field(pattern=r"^[1-9][0-9]{0,8}[smhd]$")]
DEFAULT_RETENTION = "24h"


class TopicConfig(BaseModel):
    """Accept messages from the publish tool."""

    model_config = ConfigDict(extra="forbid")


class ClockConfig(BaseModel):
    """Emit at a particular time or on a recurring schedule."""

    model_config = ConfigDict(extra="forbid")
    when: str = Field(
        description="A delay (in 1h), interval (every 5m), ISO time or five-field cron"
    )
    timezone: str | None = Field(
        default=None, description="IANA zone for cron and local times"
    )
    start: str | None = None
    until: str | None = None
    note: Note = ""
    context: Context = Field(default_factory=dict)


class AggregateConfig(BaseModel):
    """Collect future events from the named feeds."""

    model_config = ConfigDict(extra="forbid")
    sources: list[Topic] = Field(min_length=1, max_length=64)

    @field_validator("sources")
    @classmethod
    def unique_sources(cls, sources: list[str]) -> list[str]:
        if len(set(sources)) != len(sources):
            raise ValueError("List each source only once.")
        return sources


class CatalogConfig(BaseModel):
    """Watch one of the built-in public sources at its configured interval."""

    model_config = ConfigDict(extra="forbid")
    source: Topic = Field(
        json_schema_extra={"enum": [info.id for info in available_feeds()]}
    )

    @field_validator("source")
    @classmethod
    def known_source(cls, source: str) -> str:
        try:
            get_feed(source)
        except ValueError:
            raise ValueError(
                f"Unknown catalog source {source!r}. Call list_catalog to find a source ID."
            ) from None
        return source


@dataclass(frozen=True)
class FeedType(Generic[Settings]):
    """An operator-supplied, synchronous factory for a configured producer.

    Keep credentials in the factory's closure. The config is visible to every
    client of this server. Do I/O in poll() or the upstream client, never here.
    """

    name: str
    config_model: type[Settings]
    build: Callable[[Settings], Producer]
    publishable: bool = False

    def __post_init__(self) -> None:
        TypeAdapter(Topic).validate_python(self.name)


ConfigModels = Mapping[str, type[BaseModel]]
BUILTINS: ConfigModels = {
    "topic": TopicConfig,
    "clock": ClockConfig,
    "aggregate": AggregateConfig,
    "catalog": CatalogConfig,
}


def _settings(models: ConfigModels, kind: str, config: dict[str, Any]) -> BaseModel:
    model = models.get(kind)
    if model is None:
        raise ValueError(f"Unknown feed type {kind!r}. Call list_feed_types.")
    return model.model_validate(config, extra="forbid")


class Definition(BaseModel):
    """Durable feed settings and clock state. Producers are rebuilt on startup."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str = Field(default_factory=lambda: uuid4().hex)
    revision: int = Field(default=0, ge=0)
    name: Topic
    type: Topic
    config: dict[str, JsonValue]
    publishable: bool = Field(default_factory=lambda data: data.get("type") == "topic")
    inbox: bool = False
    retention: Retention | None = DEFAULT_RETENTION
    paused: bool = False
    clock: Schedule | None = None
    completed_at: AwareDatetime | None = None

    @model_validator(mode="after")
    def consistent(self) -> Definition:
        if self.inbox != (self.retention is None):
            raise ValueError("Inbox events remain until deleted. Omit retention.")
        if self.lifetime and self.lifetime > timedelta(days=366):
            raise ValueError("Use retention of at most 366 days or create an inbox.")
        if self.type == "clock":
            if (self.clock is None) != (self.completed_at is not None):
                raise ValueError("A clock needs a deadline or a completion time.")
            if self.clock and self.paused != self.clock.paused:
                raise ValueError("Inconsistent clock state.")
        elif self.clock or self.completed_at:
            raise ValueError("Only clock feeds have a deadline.")
        if self.type == "aggregate" and self.name in self.sources:
            raise ValueError("A feed cannot collect itself.")
        return self

    @property
    def sources(self) -> list[str]:
        if self.type != "aggregate":
            return []
        return AggregateConfig.model_validate(self.config).sources

    @property
    def lifetime(self) -> timedelta | None:
        if self.retention is None:
            return None
        units = {"s": 1, "m": 60, "h": 3600, "d": 86400}
        return timedelta(seconds=int(self.retention[:-1]) * units[self.retention[-1]])

    def advance(self, now: datetime) -> Definition:
        if self.clock is None or self.paused or self.clock.next_at > now:
            raise ValueError("This clock is not due.")
        following = self.clock.advance(now)
        return self.model_copy(
            update={
                "clock": following,
                "completed_at": None if following else now,
            }
        )

    @classmethod
    def create(
        cls,
        name: str,
        *,
        type: str = "topic",
        config: dict[str, Any] | None = None,
        inbox: bool = False,
        publishable: bool | None = None,
        retention: str | None = None,
        now: datetime,
        models: ConfigModels = BUILTINS,
    ) -> Definition:
        settings = _settings(models, type, {} if config is None else config)
        clock = None
        if type == "clock":
            clock = Schedule.create(name, now=now, **settings.model_dump())
        return cls(
            name=name,
            type=type,
            config=settings.model_dump(mode="json"),
            inbox=inbox,
            publishable=type == "topic" if publishable is None else publishable,
            clock=clock,
            retention=retention
            if inbox or retention is not None
            else DEFAULT_RETENTION,
        )

    def update(
        self,
        *,
        config: dict[str, Any] | None = None,
        paused: bool | None = None,
        snooze_until: str | None = None,
        retention: str | None = None,
        now: datetime,
        models: ConfigModels = BUILTINS,
    ) -> Definition:
        if all(v is None for v in (config, paused, snooze_until, retention)):
            raise ValueError("Supply config, paused, snooze_until or retention.")
        if self.completed_at:
            raise ValueError("This clock has completed. Create a new feed.")
        if self.type == "installed" and config is not None:
            raise ValueError("The server operator configures this feed.")
        if snooze_until is not None and self.clock is None:
            raise ValueError("Only clock feeds support snoozing.")

        # Reject work started before a pause/resume or a config change, even
        # when the new settings happen to match the old ones again.
        changes: dict[str, Any] = {"revision": self.revision + 1}
        if retention is not None:
            changes["retention"] = retention
        if paused is not None:
            changes["paused"] = paused
        clock = self.clock
        if config is not None:
            settings = _settings(models, self.type, self.config | config)
            values = settings.model_dump(mode="json")
            changes["config"] = values
            if clock and isinstance(settings, ClockConfig):
                if any(
                    values[k] != self.config.get(k)
                    for k in ("when", "start", "until", "timezone")
                ):
                    clock = Schedule.create(self.name, now=now, **settings.model_dump())
                    paused = (
                        self.paused
                        if paused is None and snooze_until is None
                        else paused
                    )
                else:
                    clock = clock.update(
                        now=now, note=settings.note, context=settings.context
                    )
        if clock:
            if paused is not None or snooze_until is not None:
                clock = clock.update(now=now, paused=paused, snooze_until=snooze_until)
            changes.update(clock=clock, paused=clock.paused)
        return Definition.model_validate(self.model_dump() | changes)
