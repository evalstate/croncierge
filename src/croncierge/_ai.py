"""Bind a monitor's own model to the operator's Dagster AI settings."""

from __future__ import annotations

import os
import re
from importlib import import_module
from importlib.util import find_spec
from typing import Annotated, Any, TypeVar

from pydantic import BaseModel, create_model

Config = TypeVar("Config", bound=BaseModel)

# Embedded workers get these. Pass any other key with --monitor-env or dagster_env.
PROVIDER_KEYS = ("ANTHROPIC_API_KEY", "OPENAI_API_KEY", "TYPESAFE_API_KEY")


def installed() -> bool:
    return find_spec("dagster_ai") is not None


def provider_keys() -> dict[str, str]:
    """Each monitor names its own model, so workers need every key that is set."""
    if not installed():
        return {}
    return {key: os.environ[key] for key in PROVIDER_KEYS if key in os.environ}


def bind(ai: Any, role: str, model: str) -> tuple[Any, Any]:
    """Return a client for exactly this model, and its adapter. Makes no requests.
    The operator's allowed_models and allow_external still apply."""
    sdk = import_module("dagster_ai")
    if not isinstance(ai, sdk.AI):
        raise TypeError("Pass a Dagster AI client, dagster_ai.AI(...).")
    roles = {role: model} | ({"llm": None} if role == "generator" else {})
    client = type(ai)(**(ai.model_dump() | roles))
    work = ("generate", "prompt") if role == "generator" else ("decide", "decide")
    try:
        adapter = client.route(model, *work)
    except sdk.ConfigurationError as error:
        raise ValueError(f"Cannot use this model. {error}") from None
    return client, adapter


def explain(error: Exception, model: str) -> str:
    """Say what went wrong with a model, in Dagster AI's own words."""
    errors = import_module("dagster_ai.types")
    if not isinstance(error, errors.ContextError):
        # Anything else can contain request details, such as an API key.
        return f"The model or a tool failed ({type(error).__name__})."
    key = isinstance(error, errors.ConfigurationError) and missing_key(model)
    return f"Dagster AI: {error}." + (f" {key}" if key else "")


def missing_key(model: str) -> str | None:
    """Name the environment variable this model needs, if it isn't set here.
    Dagster AI leaves it out of its error."""
    try:
        import_module("pydantic_ai.models").infer_model(model)
    except import_module("pydantic_ai.exceptions").UserError as error:
        found = re.search(r"\b[A-Z][A-Z0-9_]*_(?:KEY|TOKEN)\b", str(error))
        if found:
            return f"Set {found[0]} where the checks run to use {model}."
    except Exception:  # noqa: BLE001 - this only improves another error
        return None
    return None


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
