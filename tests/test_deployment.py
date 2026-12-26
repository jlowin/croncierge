"""Run the broker through registration and controlled code-location failures."""

import asyncio
import sys
from contextlib import suppress

import pytest
from fastmcp import Client
from pydantic import BaseModel

from croncierge import Croncierge, DagsterDeployment, Feed, FeedType, SQLiteStore
from croncierge._deployment import DeploymentSync
from croncierge._embedded import EmbeddedDagster
from croncierge._producers import declarations
from croncierge._registrations import Registration
from croncierge.cli import main


async def eventually(predicate):
    async with asyncio.timeout(6):
        while not predicate():
            await asyncio.sleep(0.01)


async def test_verified_mcp_create_edit_pause_and_delete_in_external_dagster(
    tmp_path, monkeypatch
):
    store = SQLiteStore(tmp_path / "agent.db")
    remote = DagsterDeployment(
        "https://example.org/graphql", "croncierge", token="only-on-broker"
    )
    visible = set()
    reloads = []
    checked = asyncio.Event()

    async def verify(self, expected, *, schedules, sensors):
        checked.set()
        assert self is remote
        if expected:
            [name] = expected
            assert schedules == {name + "_schedule"} and sensors == {
                "croncierge_initialize"
            }
        else:
            assert not (schedules or sensors)
        return expected == visible

    async def refresh(self):
        visible.clear()
        for feed, every in store.registered_polls():
            visible.add(Registration.of(feed, every).job)
        reloads.append(visible.copy())

    monkeypatch.setattr(DagsterDeployment, "verify", verify)
    monkeypatch.setattr(DagsterDeployment, "refresh", refresh)
    server = Croncierge(store=store, scheduler=remote)
    async with Client(server) as client:
        await asyncio.wait_for(checked.wait(), 4)
        assert not reloads
        args = {"name": "fastmcp", "package": "fastmcp", "every": "10m"}
        receipt = (await client.call_tool("create_pypi_feed", args)).structured_content
        assert receipt and receipt["check"]["status"] == "pending"
        assert receipt["check"]["location"] == "starting"
        await eventually(lambda: len(reloads) == 1)
        info = (
            await client.call_tool("get_feed", {"name": args["name"]})
        ).structured_content
        assert info and "only-on-broker" not in str(info)
        check = info["check"]
        assert check["status"] == "pending" and check["location"] == "ready"
        assert check["job"] in visible
        assert check["trigger"] == check["job"] + "_schedule"
        await client.call_tool("create_topic", {"name": "another"})
        await client.call_tool(
            "update_feed", {"name": args["name"], "config": {"every": "30m"}}
        )
        await eventually(lambda: len(reloads) == 2)
        assert reloads[0].isdisjoint(reloads[1])
        await client.call_tool("update_feed", {"name": args["name"], "paused": True})
        await eventually(lambda: len(reloads) == 3)
        assert not visible
        await client.call_tool("update_feed", {"name": args["name"], "paused": False})
        await eventually(lambda: len(reloads) == 4)
        assert visible
        await client.call_tool("delete_feed", {"name": args["name"]})
        await eventually(lambda: len(reloads) == 5)
        assert not visible


async def test_plus_serializes_publication_and_picks_up_changes_mid_refresh(
    monkeypatch,
):
    deployment = DagsterDeployment(
        "https://example.org/graphql", "croncierge", token="test", plus=True
    )
    desired = Registration(id="active", revision=1, name="test", every=259200)
    replacement = desired.model_copy(update={"revision": 2})
    sync = DeploymentSync(deployment)
    publication = asyncio.Event()
    can_finish = asyncio.Event()
    calls = []
    loaded = set()
    latest = {desired.job}

    async def verify(self, jobs, *, schedules, sensors):
        assert not schedules
        assert "croncierge_refresh" in jobs
        jobs = jobs - {"croncierge_refresh"}
        assert sensors == {name + "_sensor" for name in jobs}
        calls.append("verify")
        return jobs == loaded

    async def publish(self):
        calls.append("publish")
        publication.set()
        await can_finish.wait()

    async def refresh(self):
        calls.append("refresh")
        loaded.clear()
        loaded.update(latest)
        latest.clear()
        latest.add(replacement.job)

    monkeypatch.setattr(DagsterDeployment, "verify", verify)
    monkeypatch.setattr(DagsterDeployment, "materialize_state", publish)
    monkeypatch.setattr(DagsterDeployment, "refresh", refresh)
    task = asyncio.create_task(sync.run())
    try:
        sync.changed(frozenset([desired]))
        await asyncio.wait_for(publication.wait(), 4)
        sync.changed(frozenset([replacement]))
        sync.changed(frozenset([replacement]))
        assert calls == ["verify", "publish"]
        can_finish.set()
        await eventually(lambda: sync.status == "ready")
        assert calls == [
            "verify",
            "publish",
            "refresh",
            "verify",
            "publish",
            "refresh",
            "verify",
        ]
        assert loaded == {replacement.job}
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


async def test_deployment_outage_never_blocks_broker_or_publishes_secrets(
    tmp_path, monkeypatch, caplog
):
    deployment = DagsterDeployment("https://example.org/graphql", "croncierge")
    recovered = False

    async def verify(self, *args, **kwargs):
        if not recovered:
            raise RuntimeError("sensitive-upstream-details")
        return True

    monkeypatch.setattr(DagsterDeployment, "verify", verify)
    server = Croncierge(tmp_path / "offline.db", scheduler=deployment)
    async with Client(server):
        await server.create_feed("releases", type="pypi", config={"package": "fastmcp"})
        async with asyncio.timeout(5):
            while not (
                (check := (await server.get_feed("releases")).check)
                and check.location == "retrying"
            ):
                await asyncio.sleep(0.02)
        inbox = await server.create_feed("inbox", inbox=True)
        event = await inbox.publish("ready")
        assert (await inbox.list_events()).events == [event]
        recovered = True
        async with asyncio.timeout(5):
            while not (
                (check := (await server.get_feed("releases")).check)
                and check.location == "ready"
            ):
                await asyncio.sleep(0.02)
        assert "sensitive-upstream-details" not in caplog.text


@pytest.mark.parametrize(
    ("args", "reason"),
    [
        (["--dagster-location", "one"], "--scheduler"),
        (["--scheduler", "dagster"], "--dagster-url"),
        (
            [
                "--scheduler",
                "dagster",
                "--dagster-location",
                "one",
                "--dagster-url",
                "http://example.org/graphql",
            ],
            "HTTPS",
        ),
        (
            [
                "--scheduler",
                "dagster-plus",
                "--dagster-url",
                "https://example.org/graphql",
                "--dagster-location",
                "one",
            ],
            "--postgres",
        ),
        (
            [
                "--scheduler",
                "dagster-plus",
                "--dagster-url",
                "https://example.org/graphql",
                "--dagster-location",
                "one",
                "--postgres",
            ],
            "API token",
        ),
        (
            [
                "--scheduler",
                "dagster",
                "--dagster-location",
                "one",
                "--dagster-url",
                "https://example.org/graphql",
                "--postgres",
            ],
            "CRONCIERGE_POSTGRES_DSN",
        ),
        (["--feed-env", "MISSING_CUSTOM_KEY"], "Missing feed environment"),
        (["--feed-env", "CRONCIERGE_DAGSTER_TOKEN"], "feed-specific"),
        (["--feed-env", "CRONCIERGE_WEBHOOK_KEY"], "feed-specific"),
        (["--feed-env", "CRONCIERGE_TOKEN"], "feed-specific"),
        (["--feed-env", "CRONCIERGE_POSTGRES_DSN"], "feed-specific"),
    ],
)
def test_invalid_cli_settings_fail_before_a_server_is_started(
    args, reason, monkeypatch, capsys, tmp_path
):
    for name in (
        "CRONCIERGE_DAGSTER_TOKEN",
        "CRONCIERGE_POSTGRES_DSN",
        "MISSING_CUSTOM_KEY",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", ["croncierge", *args])
    with pytest.raises(SystemExit) as error:
        main()
    assert error.value.code == 2
    assert reason in capsys.readouterr().err


def test_plus_needs_shared_storage(tmp_path):
    plus = DagsterDeployment(
        "https://example.org/graphql", "feeds", plus=True, token="test"
    )
    with pytest.raises(ValueError, match="PostgreSQL"):
        Croncierge(tmp_path / "server.db", scheduler=plus)


def test_module_config_error_never_contains_secrets(tmp_path):
    script = tmp_path / "example.py"
    script.write_text('raise ValueError("private-key-material")')
    with pytest.raises(ValueError, match="operator") as exc:
        declarations(str(script))
    assert "private-key-material" not in str(exc.value)
    script.write_text("feed_types = ['unrecognized']")
    with pytest.raises(ValueError, match="feed_types"):
        declarations(str(script))


def test_cli_loads_trusted_module_and_only_passes_declared_variables(
    tmp_path, monkeypatch
):
    script = tmp_path / "sources.py"
    script.write_text("""from croncierge import Feed
class Source(Feed):
    async def poll(self, cursor): return None
feeds = [Source("test", every=600)]
""")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("INCLUDED", "pass")
    monkeypatch.setenv("UNRELATED", "private")
    monkeypatch.setenv("CRONCIERGE_TOKEN", "another-private-key")
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "croncierge",
            "--db",
            "test.db",
            "--feed-module",
            "./sources.py",
            "--feed-env",
            "INCLUDED",
            "--allow-feed-origin",
            "https://example.com",
        ],
    )
    launched = []
    monkeypatch.setattr(Croncierge, "run", lambda self, **kw: launched.append(self))
    main()
    [server] = launched
    runtime = server._broker.embedded
    assert isinstance(runtime, EmbeddedDagster)
    env = runtime._environment()
    assert env["INCLUDED"] == "pass"
    assert "UNRELATED" not in env and "CRONCIERGE_TOKEN" not in env
    assert env["CRONCIERGE_FEEDS_MODULE"] == str(script.resolve())
    assert env["CRONCIERGE_FEED_ORIGINS"] == "https://example.com"
    assert server._broker.store.get("test")


async def test_embedded_rejects_in_process_only_feeds_before_saving(tmp_path):
    class Source(Feed):
        async def poll(self, cursor):
            return None

    class Settings(BaseModel):
        text: str

    custom = FeedType("custom", Settings, lambda cfg: Source(cfg.text))
    server = Croncierge(tmp_path / "server.db", feed_types=[custom])
    with pytest.raises(ValueError, match="feed_module"):
        await server.create_feed("bad", type="custom", config={"text": "watch"})
    with pytest.raises(ValueError, match="feed_module"):
        server.add_feed(Source("bad"))
    assert await server.list_feeds() == []
