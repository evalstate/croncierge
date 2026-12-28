"""Public MCP capabilities come from one server's installed feed models."""

import re

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, Field
from support import Message, build_server

from croncierge import CodeMonitors, MonitorType, monitor
from croncierge._ai import installed
from croncierge._creation import creation_tool_name


class Settings(BaseModel):
    """Read the operator's registered source."""

    station: str = Field(pattern="^[A-Z]{3}$")
    every: float = Field(default=60, gt=0, description="Seconds between reads.")


class Conflicting(BaseModel):
    name: str = Field(min_length=2)
    preview: bool = True


@monitor("observations", every=60, model=Message)
async def observations(cursor):
    return None


async def test_discovery_comes_from_this_servers_models(tmp_path):
    left = build_server(
        tmp_path / "left.db",
        types=[MonitorType("observations", Settings, lambda _: observations)],
        scheduler="local",
    )
    right = build_server(tmp_path / "right.db")
    async with Client(left) as custom, Client(right) as standard:
        tools = {t.name: t for t in await custom.list_tools()}
        others = {t.name: t for t in await standard.list_tools()}
        assert len(others) == 42 + 10 * installed()
        assert set(tools) - set(others) == {"create_observations_monitor"}
        assert set(tools) > set(others)
        assert {
            "create_catalog_monitor",
        }.isdisjoint(tools | others)
        created = await right.get_plugin(CodeMonitors).create_monitor(
            "dry", type="catalog", config={"source": "pypi/fastmcp"}, preview=True
        )
        assert created.config == {"source": "pypi/fastmcp"}
        schema = tools["create_observations_monitor"].input_schema
        assert schema["additionalProperties"] is False
        assert set(schema["required"]) == {"name", "station"}
        assert schema["properties"]["every"]["exclusiveMinimum"] == 0
        assert schema["properties"]["every"]["default"] == 60
        assert "subscription" in others["create_weather_monitor"].description
        assert "subscription" in others["create_clock"].description
        assert (
            "github"
            in others["create_incident_monitor"].input_schema["properties"]["service"][
                "enum"
            ]
        )
        for invalid in [
            {"station": "x"},
            {"station": "ABC", "extra": 1},
            {"station": "ABC", "retention": "6h"},
            {"station": "ABC", "type": "clock"},
        ]:
            with pytest.raises(ToolError):
                await custom.call_tool(
                    "create_observations_monitor", {"name": "station", **invalid}
                )
        assert not await left.get_plugin(CodeMonitors).list_monitors()
        for preview in (True, False):
            result = await custom.call_tool(
                "create_observations_monitor",
                {
                    "name": "station",
                    "station": "ABC",
                    "preview": preview,
                },
            )
            assert (
                result.data["type"] == "observations"
                and result.data["preview"] == preview
            )
            assert result.data["config"] == {"station": "ABC", "every": 60}
            assert (
                bool(await left.get_plugin(CodeMonitors).list_monitors()) is not preview
            )
        assert not await right.get_plugin(CodeMonitors).list_monitors()


async def test_nested_settings_do_not_shadow_shared_controls(tmp_path):
    custom = MonitorType("owned", Conflicting, lambda _: observations)
    async with Client(
        build_server(tmp_path / "db", types=[custom], scheduler="local")
    ) as client:
        tool = next(
            t for t in await client.list_tools() if t.name == "create_owned_monitor"
        )
        assert set(tool.input_schema["properties"]) == {
            "name",
            "preview",
            "stop_n",
            "stop_at",
            "config",
        }
        assert set(tool.input_schema["required"]) == {"name", "config"}
        args = {
            "name": "local",
            "config": {"name": "upstream", "preview": False},
            "preview": True,
        }
        result = await client.call_tool(tool.name, args)
        assert result.data["name"] == "local" and result.data["preview"]
        assert result.data["config"] == {"name": "upstream", "preview": False}
        for invalid in [
            {"config": {"name": "x"}},
            {"config": {"name": "ok", "unknown": True}},
            {"other": True},
            {"config": None},
        ]:
            with pytest.raises(ToolError):
                await client.call_tool(tool.name, args | invalid)


async def test_name_mapping_is_portable_unambiguous_and_order_independent(tmp_path):
    names = [
        "incident",
        "weather",
        "sensor/data",
        "sensor.data",
        "sensor_data",
        "sensor-data",
        "X" * 96,
    ]
    names.append(
        creation_tool_name("sensor/data")
        .removeprefix("create_")
        .removesuffix("_monitor")
    )
    tools = {creation_tool_name(kind) for kind in names}
    assert len(tools) == len(names)
    assert not tools.intersection({"create_incident_monitor", "create_weather_monitor"})
    assert all(re.fullmatch(r"[A-Za-z0-9_]{1,64}", name) for name in tools)
    for index, order in enumerate((names, list(reversed(names)))):
        types = [MonitorType(kind, Settings, lambda _: observations) for kind in order]
        async with Client(
            build_server(tmp_path / f"{index}.db", types=types, scheduler="local")
        ) as client:
            listing = {tool.name: tool for tool in await client.list_tools()}
            assert tools <= listing.keys()
            for kind in names:
                tool = listing[creation_tool_name(kind)]
                assert "operator's registered source" in tool.description
                if tool.name.startswith("create__custom_"):
                    assert kind in tool.description
                result = await client.call_tool(
                    creation_tool_name(kind),
                    {"name": "dry", "station": "XYZ", "preview": True},
                )
                assert result.data["type"] == kind


class Detailed(BaseModel):
    sensor: Settings


class DetailedConflict(Detailed):
    preview: int


async def test_custom_schema_references_resolve_at_the_tool_root(tmp_path):
    from jsonschema import Draft202012Validator

    types = [
        MonitorType("articles", Detailed, lambda _: observations),
        MonitorType("nested", DetailedConflict, lambda _: observations),
    ]
    async with Client(
        build_server(tmp_path / "refs.db", types=types, scheduler="local")
    ) as client:
        tools = {t.name: t for t in await client.list_tools()}
        assert "quiet baseline" not in tools["create_articles_monitor"].description
        assert "config" in tools["update_code_monitor"].description
        for kind in ("articles", "nested"):
            tool = tools[creation_tool_name(kind)]
            schema = tool.input_schema
            # FastMCP may inline references before delivering the schema.
            assert (
                "$defs"
                in (
                    Detailed if kind == "articles" else DetailedConflict
                ).model_json_schema()
            )
            args = {"name": "dry", "preview": True}
            sensor = {"station": "ABC"}
            if kind == "articles":
                args["sensor"] = sensor
            else:
                args["config"] = {"preview": 5, "sensor": sensor}
            validator = Draft202012Validator(schema)
            validator.validate(args)
            response = await client.call_tool(tool.name, args)
            assert response.data["config"]["sensor"]["station"] == "ABC"
            sensor["station"] = "bad"
            assert not validator.is_valid(args)
            with pytest.raises(ToolError):
                await client.call_tool(tool.name, args)
