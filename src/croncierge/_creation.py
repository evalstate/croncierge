"""Give agents a tool to create each type of clock, channel and monitor."""

from __future__ import annotations

import json
import re
from collections.abc import Awaitable, Callable
from hashlib import sha256
from typing import Any

from fastmcp.exceptions import ToolError
from fastmcp.tools import Tool, ToolResult
from mcp.types import TextContent, ToolAnnotations
from pydantic import BaseModel, ConfigDict, Field, ValidationError, create_model

from .definitions import UNSTOPPABLE, ConfigModels, EventCount, Retention
from .models import Topic

_SHORT = {"channel", "clock"}
_ALIASES = {"rain": "weather", "incidents": "incident"}


def creation_tool_name(kind: str) -> str:
    """Return a stable, portable tool name independent of other registrations."""
    if kind in _SHORT:
        return f"create_{kind}"
    stem = _ALIASES.get(kind, kind)
    if (
        kind in _ALIASES.values()
        or stem.startswith("_custom_")
        or not re.fullmatch(r"[A-Za-z0-9_]{1,49}", stem)
    ):
        # Reserve this prefix so even a custom name spelling the mangled form
        # cannot shadow another type. Stay within common 64-character limits.
        slug = re.sub(r"[^a-zA-Z0-9_]", "_", kind)[:24]
        stem = f"_custom_{slug}_{sha256(kind.encode()).hexdigest()[:16]}"
    return f"create_{stem}_monitor"


class _Options(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    name: Topic = Field(
        description="A name you choose. Subscribe and read events with it. "
        "Use letters, digits, _, ., / and -."
    )
    preview: bool = Field(
        False, description="Validate without saving or starting anything."
    )


class _ChannelOptions(_Options):
    retention: Retention | None = Field(
        None, description="How long to keep messages, in s, m, h or d. Defaults to 30d."
    )


class _StopOptions(_Options):
    stop_n: EventCount | None = Field(
        None,
        description="Turn it off after this many events. Use 1 to hear about something once.",
    )
    stop_at: str | None = Field(
        None,
        description="Turn it off at this time, as a delay such as 'in 30d' or an ISO time with a UTC offset.",
    )


_STOPS = _StopOptions.model_fields.keys() - _Options.model_fields.keys()


def _parameters(
    model: type[BaseModel], options_model: type[_Options]
) -> tuple[dict[str, Any], bool]:
    settings = model.model_json_schema()
    fields = settings.get("properties")
    if fields is None or options_model.model_fields.keys() & fields.keys():
        # Keep the entire settings object typed when its keys would collide.
        nested = create_model(
            "CreateRequest", __base__=options_model, config=(model, ...)
        )
        return nested.model_json_schema(), True
    options = options_model.model_json_schema()
    settings["properties"] = {
        "name": options["properties"].pop("name"),
        **fields,
        **options["properties"],
    }
    settings["required"] = ["name", *settings.get("required", [])]
    settings["additionalProperties"] = False
    return settings, False


class CreationTool(Tool):
    """Only the operator supplies the constructor and the type."""

    create: Callable[..., Awaitable[Any]] = Field(exclude=True)
    kind: str = Field(exclude=True)
    options: type[_Options] = Field(exclude=True)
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
                raise ValueError("Supply the settings in config.")
            options = self.options.model_validate(params)
        else:
            options = self.options.model_validate(
                {k: params.pop(k) for k in self.options.model_fields if k in params}
            )
            config = params
        result = await self.create(
            type=self.kind, config=config, **options.model_dump()
        )
        reply = self.convert_result(result)
        if (subscription := result.subscription) and not result.preview:
            arguments = subscription["arguments"]
            text = (
                f"Created. To be woken by it, subscribe to {subscription['name']} "
                f"with {json.dumps(arguments)}."
            )
            if "agent" in arguments:
                text += " Use your own name as agent."
            reply.content = [TextContent(type="text", text=text), *reply.content]
        return reply


def creation_tools(
    create: Callable[..., Awaitable[Any]], models: ConfigModels
) -> list[CreationTool]:
    """Build one creation tool for each type."""
    receipt = Tool.from_function(create)
    tools = []
    for kind, model in models.items():
        if kind == "catalog":
            continue
        # Clocks and agents define their own endings in their settings.
        stops = kind not in UNSTOPPABLE and not _STOPS & model.model_fields.keys()
        if kind == "channel":
            options = _ChannelOptions
        else:
            options = _StopOptions if stops else _Options
        parameters, nested = _parameters(model, options)
        name = creation_tool_name(kind)
        description = (model.__doc__ or "").strip()
        if not description or name.startswith("create__custom_"):
            description = f"Create a monitor of type {kind}. {description}".strip()
        if kind in {"pypi", "github", "npm", "incidents", "earthquake"}:
            description += " The first check records a quiet baseline."
        if kind != "channel":
            description += " The result has the subscription to make. Make it first, with the name you chose, to catch an event that comes at once."
        tools.append(
            CreationTool(
                name=name,
                description=description,
                parameters=parameters,
                annotations=ToolAnnotations(
                    destructive_hint=False, idempotent_hint=False
                ),
                output_schema=receipt.output_schema,
                return_type=receipt.return_type,
                kind=kind,
                options=options,
                create=create,
                nested=nested,
            )
        )
    return tools
