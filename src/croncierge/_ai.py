"""Bind a monitor's own model to the operator's Dagster AI settings."""

from __future__ import annotations

import re
from importlib import import_module
from importlib.util import find_spec
from typing import Annotated, Any, TypeVar

from pydantic import BaseModel, create_model

Config = TypeVar("Config", bound=BaseModel)

# The CLI passes these to embedded workers. Name any other key with --monitor-env.
PROVIDER_KEYS = ("ANTHROPIC_API_KEY", "OPENAI_API_KEY", "TYPESAFE_API_KEY")


def installed() -> bool:
    return find_spec("dagster_ai") is not None


def bind(ai: Any, role: str, model: str) -> tuple[Any, Any]:
    """Return a client for exactly this model, and its adapter. Makes no requests.
    The operator's allowed_models and allow_external still apply."""
    sdk = import_module("dagster_ai")
    if not isinstance(ai, sdk.AI) or ai.fallbacks:
        raise ValueError("Bind a Dagster AI client without fallbacks.")
    client = type(ai)(**(ai.model_dump() | {role: model}))
    work = ("generate", "prompt") if role == "generator" else ("decide", "decide")
    try:
        adapter = client.route(model, *work)
    except sdk.ConfigurationError as error:
        raise ValueError(f"Cannot use this model. {error}") from None
    if adapter.external and client.allow_external is not True:
        raise ValueError("External inference requires explicit allow_external=True.")
    return client, adapter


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


def with_default(
    config: type[Config], model: str | None, doc: str = ""
) -> type[Config]:
    """Show the operator's default model, or leave model required without one."""
    fields: dict[str, Any] = {}
    if model:
        info = config.model_fields["model"]
        fields["model"] = (Annotated[str, info], model)
    return create_model(
        config.__name__,
        __base__=config,
        __doc__=" ".join(filter(None, [config.__doc__, doc])),
        **fields,
    )
