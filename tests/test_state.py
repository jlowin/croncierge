"""Exercise real component discovery, run execution and versioned state locally."""

import json
from importlib import import_module
from pathlib import Path
from shutil import copytree
from uuid import uuid4

import dagster as dg

from croncierge import _components
from croncierge.dagster import FeedLibrary


def test_versioned_feed_library(tmp_path, monkeypatch):
    example = Path(__file__).resolve().parents[1] / "examples" / "dagster_plus"
    copytree(example, tmp_path, dirs_exist_ok=True)
    monkeypatch.syspath_prepend(str(tmp_path))
    defs = import_module("croncierge_location.definitions").defs

    (tmp_path / "dagster.yaml").write_text(
        "telemetry:\n  enabled: false\n"
        "defs_state_storage:\n"
        "  module: dagster._core.storage.defs_state.blob_storage_state_storage\n"
        "  class: UPathDefsStateStorage\n"
        f"  config:\n    base_path: '{tmp_path / 'blob'}'\n"
    )

    manifest = json.dumps(
        [{"name": "releases", "id": uuid4().hex, "revision": 0, "every": 600.0}]
    )
    monkeypatch.setattr(_components, "snapshot", lambda: manifest)
    key = FeedLibrary().defs_state_config.key

    def assert_empty(defs):
        assert [j.name for j in defs.jobs] == ["croncierge_refresh"]
        assert not defs.schedules

    with dg.DagsterInstance.local_temp(str(tmp_path)) as instance:
        store = instance.defs_state_storage
        assert store is not None
        tree = dg.ComponentTree.for_project(path_within_project=tmp_path)
        initial = tree.build_defs()
        assert_empty(initial)
        assert_empty(defs())
        assert store.get_latest_version(key) is None

        refresh = initial.resolve_job_def("croncierge_refresh")
        assert refresh.execute_in_process(instance=instance).success
        version = store.get_latest_version(key)
        assert version
        assert_empty(tree.build_defs())
        published = tree.reload_with_state([key])
        dg.Definitions.validate_loadable(published)
        assert len(list(published.jobs or [])) == 2
        assert len(list(published.schedules or [])) == 1

    with dg.DagsterInstance.local_temp(str(tmp_path)) as instance:
        manifest = "invalid"
        tree = dg.ComponentTree.for_project(path_within_project=tmp_path)
        restored = tree.build_defs()
        assert len(list(restored.schedules or [])) == 1
        refresh = restored.resolve_job_def("croncierge_refresh")
        store = instance.defs_state_storage
        assert store is not None
        assert not refresh.execute_in_process(
            instance=instance, raise_on_error=False
        ).success
        assert store.get_latest_version(key) == version

        manifest = "[]"
        assert refresh.execute_in_process(instance=instance).success
        assert store.get_latest_version(key) not in (None, version)
        assert_empty(tree.reload_with_state([key]))
