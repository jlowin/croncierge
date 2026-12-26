"""Public MCP capabilities come from one server's installed feed models."""

import re

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, Field

from croncierge import Croncierge, FeedType, feed
from croncierge.feed_provider import creation_tool_name


class Settings(BaseModel):
    """Read the operator's registered source."""

    station: str = Field(pattern="^[A-Z]{3}$")
    every: float = Field(default=60, gt=0, description="Seconds between reads.")


class Conflicting(BaseModel):
    name: str = Field(min_length=2)
    preview: bool = True


@feed("observations", every=60)
async def observations(cursor):
    return None


async def test_discovery_comes_from_this_servers_models(tmp_path):
    left = Croncierge(
        tmp_path / "left.db",
        feed_types=[FeedType("observations", Settings, lambda _: observations)],
        catalog=False,
        scheduler="local",
    )
    right = Croncierge(tmp_path / "right.db")
    async with Client(left) as custom, Client(right) as standard:
        tools = {t.name: t for t in await custom.list_tools()}
        others = {t.name: t for t in await standard.list_tools()}
        assert len(others) == 16
        assert set(tools) - set(others) == {"create_observations_feed"}
        assert set(others) - set(tools) == {
            "create_pypi_feed",
            "create_npm_feed",
            "create_github_feed",
            "create_incident_feed",
            "create_weather_feed",
            "create_earthquake_feed",
        }
        assert {
            "create_feed",
            "create_catalog_feed",
            "list_feed_types",
            "list_catalog",
        }.isdisjoint(tools | others)
        assert not (await left.list_catalog())
        assert "catalog" in {t.type for t in await right.list_feed_types()}
        assert await right.list_catalog("fastmcp")
        created = await right.create_feed(
            "dry", type="catalog", config={"source": "fastmcp"}, preview=True
        )
        assert created.config == {"source": "fastmcp"}
        schema = tools["create_observations_feed"].input_schema
        assert schema["additionalProperties"] is False
        assert set(schema["required"]) == {"name", "station"}
        assert schema["properties"]["every"]["exclusiveMinimum"] == 0
        assert schema["properties"]["every"]["default"] == 60
        assert "Subscribe" in others["create_weather_feed"].description
        assert "Subscribe" in others["create_clock"].description
        assert (
            "github"
            in others["create_incident_feed"].input_schema["properties"]["service"][
                "enum"
            ]
        )
        for invalid in [
            {"station": "x"},
            {"station": "ABC", "extra": 1},
            {"station": "ABC", "inbox": "true"},
            {"station": "ABC", "type": "clock"},
        ]:
            with pytest.raises(ToolError):
                await custom.call_tool(
                    "create_observations_feed", {"name": "station", **invalid}
                )
        assert not await left.list_feeds()
        for preview in (True, False):
            result = await custom.call_tool(
                "create_observations_feed",
                {
                    "name": "station",
                    "station": "ABC",
                    "retention": "6h",
                    "preview": preview,
                },
            )
            assert result.data.type == "observations" and result.data.preview == preview
            assert result.data.config == {"station": "ABC", "every": 60}
            assert result.data.retention == "6h"
            assert bool(await left.list_feeds()) is not preview
        assert not await right.list_feeds()


async def test_nested_settings_do_not_shadow_shared_controls(tmp_path):
    custom = FeedType("owned", Conflicting, lambda _: observations)
    async with Client(
        Croncierge(tmp_path / "db", feed_types=[custom], scheduler="local")
    ) as client:
        tool = next(
            t for t in await client.list_tools() if t.name == "create_owned_feed"
        )
        assert set(tool.input_schema["properties"]) == {
            "name",
            "inbox",
            "retention",
            "preview",
            "config",
        }
        assert set(tool.input_schema["required"]) == {"name", "config"}
        args = {
            "name": "local",
            "config": {"name": "upstream", "preview": False},
            "preview": True,
        }
        result = await client.call_tool(tool.name, args)
        assert result.data.name == "local" and result.data.preview
        assert result.data.config == {"name": "upstream", "preview": False}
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
        creation_tool_name("sensor/data").removeprefix("create_").removesuffix("_feed")
    )
    tools = {creation_tool_name(kind) for kind in names}
    assert len(tools) == len(names)
    assert not tools.intersection({"create_incident_feed", "create_weather_feed"})
    assert all(re.fullmatch(r"[A-Za-z0-9_]{1,64}", name) for name in tools)
    for index, order in enumerate((names, list(reversed(names)))):
        types = [FeedType(kind, Settings, lambda _: observations) for kind in order]
        async with Client(
            Croncierge(tmp_path / f"{index}.db", feed_types=types, scheduler="local")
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
                assert result.data.type == kind


class Detailed(BaseModel):
    sensor: Settings


class DetailedConflict(Detailed):
    inbox: int


async def test_custom_schema_references_resolve_at_the_tool_root(tmp_path):
    from jsonschema import Draft202012Validator

    types = [
        FeedType("articles", Detailed, lambda _: observations),
        FeedType("nested", DetailedConflict, lambda _: observations),
    ]
    async with Client(
        Croncierge(tmp_path / "refs.db", feed_types=types, scheduler="local")
    ) as client:
        tools = {t.name: t for t in await client.list_tools()}
        assert "quiet baseline" not in tools["create_articles_feed"].description
        assert (
            "config" in tools["update_feed"].description
            and "get_feed" in tools["update_feed"].description
        )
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
                args["config"] = {"inbox": 5, "sensor": sensor}
            validator = Draft202012Validator(schema)
            validator.validate(args)
            response = await client.call_tool(tool.name, args)
            assert response.data.config["sensor"]["station"] == "ABC"
            sensor["station"] = "bad"
            assert not validator.is_valid(args)
            with pytest.raises(ToolError):
                await client.call_tool(tool.name, args)
