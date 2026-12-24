from datetime import UTC, datetime, timedelta

import pytest
from pydantic import BaseModel, ConfigDict

from croncierge.definitions import Definition, TopicConfig

NOW = datetime(2026, 12, 22, 16, 2, tzinfo=UTC)


def test_topic_defaults_and_inbox_retention():
    topic = Definition.create("updates", now=NOW)
    assert topic.type == "topic"
    assert topic.name == "updates"
    assert topic.config == {}
    assert topic.publishable
    assert topic.retention == "24h"
    assert topic.clock is None

    inbox = Definition.create("inbox", inbox=True, now=NOW)
    assert inbox.inbox
    assert inbox.retention is None


@pytest.mark.parametrize("retention", ["never", "0s", "-1d"])
def test_rejects_invalid_retention(retention):
    with pytest.raises(ValueError):
        Definition.create("updates", retention=retention, now=NOW)


def test_updates_retention_without_changing_identity():
    topic = Definition.create("updates", now=NOW)
    updated = topic.update(retention="1d", now=NOW)
    assert updated.id == topic.id
    assert updated.retention == "1d"
    assert topic.retention == "24h"


def test_rejects_inbox_with_retention():
    with pytest.raises(ValueError):
        Definition.create("inbox", inbox=True, retention="1d", now=NOW)


def test_clock_note_update_preserves_relative_deadline_and_completion():
    alarm = Definition.create(
        "alarm", type="clock", config={"when": "in 20m", "note": "before"}, now=NOW
    )
    updated = alarm.update(config={"note": "after"}, now=NOW + timedelta(minutes=5))
    assert updated.id == alarm.id
    assert alarm.clock is not None and updated.clock is not None
    assert updated.clock.note == "after"
    assert updated.clock.next_at == alarm.clock.next_at == NOW + timedelta(minutes=20)
    completed = updated.advance(updated.clock.next_at)
    assert completed.clock is None
    assert completed.completed_at == NOW + timedelta(minutes=20)


def test_clock_pause_and_snooze_preserve_recurring_cadence():
    alarm = Definition.create(
        "alarm", type="clock", config={"when": "every 5m"}, now=NOW
    )
    paused = alarm.update(paused=True, now=NOW)
    assert paused.paused
    resumed = paused.update(paused=False, now=NOW + timedelta(minutes=6))
    assert not resumed.paused
    assert resumed.clock is not None
    assert resumed.clock.next_at == NOW + timedelta(minutes=10)

    snooze = NOW + timedelta(minutes=12)
    snoozed = resumed.update(snooze_until=snooze.isoformat(), now=NOW)
    assert snoozed.clock is not None
    assert snoozed.clock.next_at == snooze
    next_run = snoozed.advance(snooze)
    assert next_run.clock is not None
    assert next_run.clock.next_at == NOW + timedelta(minutes=15)


def test_rejects_pausing_and_snoozing_together():
    alarm = Definition.create(
        "alarm", type="clock", config={"when": "every 5m"}, now=NOW
    )
    with pytest.raises(ValueError):
        alarm.update(
            paused=True,
            snooze_until=(NOW + timedelta(minutes=10)).isoformat(),
            now=NOW,
        )


@pytest.mark.parametrize(
    ("feed_type", "config"),
    [
        ("topic", {"when": "in 5m"}),
        ("clock", {"when": "in 5m", "typo": True}),
        ("clock", {"when": "in 5m", "note": 42}),
        ("aggregate", {"sources": []}),
        ("aggregate", {"sources": ["source", "source"]}),
        ("aggregate", {"sources": ["updates"]}),
        ("missing", {}),
    ],
)
def test_rejects_invalid_feed_definition(feed_type, config):
    with pytest.raises(ValueError):
        Definition.create("updates", type=feed_type, config=config, now=NOW)


def test_custom_definition_uses_supplied_schema_for_creation_and_updates():
    class Settings(BaseModel):
        model_config = ConfigDict(extra="forbid", strict=True)
        interval: int

    models = {"example": Settings}
    definition = Definition.create(
        "updates", type="example", config={"interval": 30}, models=models, now=NOW
    )

    assert definition.type == "example"
    assert definition.config == {"interval": 30}
    updated = definition.update(config={"interval": 60}, models=models, now=NOW)
    assert updated.config == {"interval": 60}

    with pytest.raises(ValueError):
        Definition.create(
            "updates", type="example", config={"interval": "30"}, models=models, now=NOW
        )
    with pytest.raises(ValueError):
        definition.update(config={"interval": "60"}, models=models, now=NOW)


def test_catalog_type_requires_a_schema_in_the_configured_models():
    config = {"source": "fastmcp"}
    default = Definition.create("releases", type="catalog", config=config, now=NOW)
    assert default.config == config

    with pytest.raises(ValueError):
        Definition.create(
            "releases",
            type="catalog",
            config=config,
            models={"topic": TopicConfig},
            now=NOW,
        )


def test_catalog_source_must_be_an_allowed_identifier():
    with pytest.raises(ValueError):
        Definition.create(
            "external",
            type="catalog",
            config={"source": "not-a-catalog-feed"},
            now=NOW,
        )
