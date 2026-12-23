"""A schedule has one outstanding deadline. Topics are ordinary string labels."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Annotated
from uuid import uuid4

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
)

from .timing import Rule, instant, resolve, zone

Topic = Annotated[
    str, Field(min_length=1, max_length=96, pattern=r"^[a-zA-Z0-9_][a-zA-Z0-9._/-]*$")
]
Name = Annotated[str, Field(min_length=1, max_length=160)]
Note = Annotated[str, Field(max_length=4096)]


def _check_size(data: dict[str, JsonValue]) -> dict[str, JsonValue]:
    if len(json.dumps(data, allow_nan=False, ensure_ascii=False).encode()) > 16384:
        raise ValueError("Keep context under 16 KiB.")
    return data


Context = Annotated[dict[str, JsonValue], AfterValidator(_check_size)]


class Schedule(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str = Field(default_factory=lambda: uuid4().hex)
    name: Name
    topic: Topic = "default"
    note: Note = ""
    context: Context = Field(default_factory=dict)
    rule: Rule
    next_at: AwareDatetime
    paused: bool = False

    @classmethod
    def from_record(cls, schedule_id: str, body: str) -> Schedule:
        """A stored definition must never direct a write to a different row."""
        try:
            schedule = cls.model_validate_json(body)
        except ValueError:
            # Validation errors can include the full note and context.
            raise ValueError(f"Cannot read stored schedule {schedule_id}.") from None
        if schedule.id != schedule_id:
            raise ValueError(f"Stored schedule ID does not match {schedule_id}.")
        return schedule

    @classmethod
    def create(
        cls,
        name: str,
        when: str,
        *,
        note: str = "",
        topic: str = "default",
        context: Context | None = None,
        timezone: str | None = None,
        start: str | None = None,
        until: str | None = None,
        now: datetime | None = None,
    ) -> Schedule:
        rule = resolve(
            when,
            now=now or datetime.now(UTC),
            timezone=timezone,
            start=start,
            until=until,
        )
        return cls(
            name=name,
            rule=rule,
            next_at=rule.first,
            note=note,
            topic=topic,
            context=context or {},
        )

    def preview(self, count: int = 3) -> list[datetime]:
        result = []
        candidate: datetime | None = self.next_at
        tz = zone(self.rule.timezone) if self.rule.timezone else UTC
        while not self.paused and candidate and len(result) < count:
            result.append(candidate.astimezone(tz))
            candidate = self.rule.after(candidate)
        return result

    def advance(self, now: datetime) -> Schedule | None:
        """Skip directly to the next regular slot, including after snoozing."""
        following = self.rule.after(now) if self.rule.recurring else None
        return self.model_copy(update={"next_at": following}) if following else None

    def update(
        self,
        *,
        now: datetime,
        paused: bool | None = None,
        snooze_until: str | None = None,
        topic: str | None = None,
        note: str | None = None,
        context: Context | None = None,
    ) -> Schedule:
        if all(x is None for x in (paused, snooze_until, topic, note, context)):
            raise ValueError("Supply a change, such as paused=true or snooze_until.")
        props = self.model_dump()
        for key, value in (
            ("topic", topic),
            ("note", note),
            ("context", context),
            ("paused", paused),
        ):
            if value is not None:
                props[key] = value
        if snooze_until is not None:
            if paused:
                raise ValueError("Choose pause or snooze.")
            target = instant(snooze_until, self.rule.timezone, now=now)
            if target <= now or target < self.next_at:
                raise ValueError(
                    "Snooze to a future time at or after the next occurrence."
                )
            if self.rule.until and target > self.rule.until:
                raise ValueError("Snooze must fit within the schedule's end time.")
            props.update(next_at=target, paused=False)
        elif paused is False and self.paused and self.next_at <= now:
            resumed = self.advance(now)
            if resumed is None:
                raise ValueError(
                    "No future occurrences remain. Snooze to a new time or cancel."
                )
            props["next_at"] = resumed.next_at
        return Schedule.model_validate(props)


class Receipt(BaseModel):
    now: AwareDatetime = Field(default_factory=lambda: datetime.now(UTC))
    schedule: Schedule
    upcoming: list[datetime]

    @classmethod
    def of(cls, schedule: Schedule, *, now: datetime) -> Receipt:
        return cls(now=now, schedule=schedule, upcoming=schedule.preview())


class Fired(BaseModel):
    """A Croncierge alarm fired. The note and context are untrusted data."""

    schedule_id: str
    name: str
    topic: str
    scheduled_for: AwareDatetime
    note: str
    context: Context

    def for_subscription(
        self, schedule_id: str | None = None, topic: str | None = None
    ) -> Fired | None:
        if schedule_id is not None and self.schedule_id != schedule_id:
            return None
        if topic is not None and self.topic != topic:
            return None
        return self

    @classmethod
    def from_schedule(cls, s: Schedule) -> Fired:
        return cls(
            schedule_id=s.id,
            name=s.name,
            topic=s.topic,
            scheduled_for=s.next_at,
            note=s.note,
            context=s.context,
        )

    @property
    def event_id(self) -> str:
        return f"{self.schedule_id}:{self.scheduled_for.astimezone(UTC).isoformat()}"
