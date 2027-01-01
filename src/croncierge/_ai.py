"""Bind a monitor's own model to the operator's Dagster AI settings."""

from __future__ import annotations

import re
from importlib import import_module
from typing import Annotated, Any, TypeVar

from pydantic import BaseModel, create_model

Config = TypeVar("Config", bound=BaseModel)


def bind(ai: Any, role: str, model: str) -> tuple[Any, Any]:
    """Return a client for exactly this model, and its adapter. Makes no requests.
    The operator's allowed_models and allow_external still apply."""
    sdk = import_module("dagster_ai")
    if not isinstance(ai, sdk.AI):
        raise TypeError("Pass a Dagster AI client, dagster_ai.AI(...).")
    roles = {role: model} | ({"llm": None} if role == "generator" else {})
    # Dumping a cache that is a Dagster resource would leave only its settings.
    settings = ai.model_dump(exclude={"cache"}) | {"cache": ai.cache}
    client = type(ai)(**(settings | roles))
    work = ("generate", "prompt") if role == "generator" else ("decide", "decide")
    try:
        adapter = client.route(model, *work)
    except sdk.ConfigurationError as error:
        raise ValueError(f"Cannot use this model. {error}") from None
    return client, adapter


def explain(error: Exception) -> str:
    """Say what went wrong with a model, in Dagster AI's own words."""
    errors = import_module("dagster_ai.types")
    if not isinstance(error, errors.ContextError):
        # Anything else can contain request details, such as an API key.
        return f"The model or a tool failed ({type(error).__name__})."
    # A decision's error starts with its request ID, which means nothing to an agent.
    reason = re.sub(r"^[0-9a-f]{12} ", "", str(error))
    return f"Dagster AI: {reason}."


def missing_key(model: str) -> str | None:
    """Name the environment variable this model needs, if it isn't set here.
    Dagster AI only says so once a check runs."""
    try:
        import_module("pydantic_ai.models").infer_model(model)
    except import_module("pydantic_ai.exceptions").UserError as error:
        found = re.search(r"\b[A-Z][A-Z0-9_]*_(?:KEY|TOKEN)\b", str(error))
        if found:
            return f"Set {found[0]} where the checks run to use {model}."
    except Exception:  # noqa: BLE001 - this only improves another error
        return None
    return None


def reads_keys(ai: Any) -> bool:
    """Whether a client only gets its keys from the environment. A subclass can bring
    its own, and a fallback can stand in for a model without one."""
    if ai is None:
        return True
    return type(ai) is import_module("dagster_ai").AI and not ai.fallbacks


def with_defaults(config: type[Config], doc: str = "", **values: Any) -> type[Config]:
    """Show the operator's defaults. A field without one stays as it is."""
    fields: dict[str, Any] = {}
    for name, value in values.items():
        if value is not None:
            info = config.model_fields[name]
            fields[name] = (Annotated[info.annotation, info], value)  # ty: ignore[invalid-type-form]
    return create_model(
        config.__name__,
        __base__=config,
        __doc__=" ".join(filter(None, [config.__doc__, doc])),
        **fields,
    )
