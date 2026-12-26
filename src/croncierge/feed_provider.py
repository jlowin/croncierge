"""Expose the server's installed feed settings as individual MCP creation tools."""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable
from hashlib import sha256
from typing import Any

from fastmcp.exceptions import ToolError
from fastmcp.server.providers import LocalProvider
from fastmcp.tools import Tool, ToolResult
from mcp.types import ToolAnnotations
from pydantic import BaseModel, ConfigDict, Field, ValidationError, create_model

from .definitions import ConfigModels, Retention
from .models import Topic

_SHORT = {"topic", "clock", "aggregate"}
_ALIASES = {"rain": "weather", "incidents": "incident"}


def creation_tool_name(kind: str) -> str:
    """Return a stable, portable tool name independent of other registrations."""
    if kind in _SHORT:
        return f"create_{kind}"
    stem = _ALIASES.get(kind, kind)
    if (
        kind in _ALIASES.values()
        or stem.startswith("_custom_")
        or not re.fullmatch(r"[A-Za-z0-9_]{1,52}", stem)
    ):
        # Reserve this prefix so even a custom name spelling the mangled form
        # cannot shadow another type. Stay within common 64-character limits.
        slug = re.sub(r"[^a-zA-Z0-9_]", "_", kind)[:27]
        stem = f"_custom_{slug}_{sha256(kind.encode()).hexdigest()[:16]}"
    return f"create_{stem}_feed"


class _Options(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    name: Topic = Field(description="Local feed name for subscriptions and history.")
    inbox: bool = Field(
        False, description="Keep events until deleted. Omit retention when true."
    )
    retention: Retention | None = Field(
        None, description="Event lifetime in s, m, h or d. Defaults to 24h."
    )
    preview: bool = Field(
        False, description="Validate without saving or starting a feed."
    )


def _parameters(model: type[BaseModel]) -> tuple[dict[str, Any], bool]:
    settings = model.model_json_schema()
    fields = settings.get("properties")
    if fields is None or _Options.model_fields.keys() & fields.keys():
        # Keep the entire settings object typed when its keys would collide.
        nested = create_model("FeedRequest", __base__=_Options, config=(model, ...))
        return nested.model_json_schema(), True
    options = _Options.model_json_schema()
    settings["properties"] = {
        "name": options["properties"].pop("name"),
        **fields,
        **options["properties"],
    }
    settings["required"] = ["name", *settings.get("required", [])]
    settings["additionalProperties"] = False
    return settings, False


class _CreateFeed(Tool):
    """Only the operator supplies the constructor and feed kind."""

    create: Callable[..., Awaitable[Any]] = Field(exclude=True)
    kind: str = Field(exclude=True)
    nested: bool = Field(exclude=True)

    async def run(self, arguments: dict[str, Any]) -> ToolResult:
        try:
            return await self._create(arguments.copy())
        except ValidationError as exc:
            # A custom Tool must make Pydantic failures actionable for the
            # client. Never include the submitted values in diagnostics.
            error = exc.errors(include_input=False)[0]
            field = ".".join(map(str, error["loc"])) or "settings"
            raise ToolError(f"{field}: {error['msg']}") from None

    async def _create(self, params: dict[str, Any]) -> ToolResult:
        if self.nested:
            config = params.pop("config", None)
            if not isinstance(config, dict):
                raise ValueError("Supply feed settings in config.")
            options = _Options.model_validate(params)
        else:
            options = _Options.model_validate(
                {k: params.pop(k) for k in _Options.model_fields if k in params}
            )
            config = params
        result = await self.create(
            type=self.kind, config=config, **options.model_dump()
        )
        return self.convert_result(result)


class FeedProvider(LocalProvider):
    """Build only the creation tools installed on this server."""

    def __init__(self, create: Callable[..., Awaitable[Any]], models: ConfigModels):
        super().__init__()
        receipt = Tool.from_function(create)
        for kind, model in models.items():
            if kind == "catalog":
                continue
            parameters, nested = _parameters(model)
            name = creation_tool_name(kind)
            description = (model.__doc__ or "").strip()
            if not description or name.startswith("create__custom_"):
                description = f"Create a feed of type {kind}. {description}".strip()
            if kind == "clock":
                description += " Use an IANA timezone for cron or local times."
            if kind in {"pypi", "github", "npm", "incidents", "earthquake"}:
                description += " The first check records a quiet baseline."
            if kind not in {"topic", "aggregate"}:
                description += " Subscribe to feed.event by name before creating the feed to catch immediate events."
            self.add_tool(
                _CreateFeed(
                    name=name,
                    description=description,
                    parameters=parameters,
                    annotations=ToolAnnotations(
                        destructive_hint=False, idempotent_hint=False
                    ),
                    output_schema=receipt.output_schema,
                    return_type=receipt.return_type,
                    kind=kind,
                    create=create,
                    nested=nested,
                )
            )
