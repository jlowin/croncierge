"""Versioned feed registrations for a dedicated Dagster+ code location."""

from pathlib import Path

import dagster as dg
from dagster.components import DefsStateConfig, DefsStateConfigArgs


class FeedLibrary(dg.StateBackedComponent):
    """Load the last published feed library, even when the broker is offline."""

    @property
    def defs_state_config(self) -> DefsStateConfig:
        return DefsStateConfig(
            key="croncierge-feeds",
            management_type=DefsStateConfigArgs.versioned_state_storage().management_type,
            refresh_if_dev=False,
        )

    def write_state_to_path(self, state_path: Path) -> None:
        from ._components import definitions, snapshot

        manifest = snapshot()
        # A broken version could prevent even the refresh job from loading.
        dg.Definitions.validate_loadable(definitions(manifest))
        state_path.write_text(manifest, encoding="utf-8")

    def build_defs_from_state(
        self, context: dg.ComponentLoadContext, state_path: Path | None
    ) -> dg.Definitions:
        from ._components import definitions

        project_root = context.project_root

        @dg.op
        async def publish_feed_library() -> None:
            await self.refresh_state(project_root)

        @dg.job
        def croncierge_refresh():
            """Publish a state version. The operator then requests a location refresh."""
            publish_feed_library()

        manifest = state_path.read_text(encoding="utf-8") if state_path else "[]"
        return dg.Definitions.merge(
            definitions(manifest), dg.Definitions(jobs=[croncierge_refresh])
        )
