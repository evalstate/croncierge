"""Form-driven USGS and Statuspage polling, using only local snapshots."""

from datetime import UTC, datetime

import httpx2
import pytest
from fastmcp import Client
from support import build_server

from croncierge import (
    CodeMonitors,
    Monitor,
    SQLiteStore,
    catalog,
    public_monitor,
    public_sources,
)
from croncierge.definitions import Definition

NOW = datetime(2026, 12, 25, tzinfo=UTC)


async def test_public_forms_are_offline_and_operator_controlled(tmp_path, monkeypatch):
    def offline():
        pytest.fail("Discovery and preview must not open an HTTP client")

    monkeypatch.setattr(catalog, "_client", offline)
    server = build_server(tmp_path / "forms.db")
    async with Client(server) as client:
        tools = {tool.name: tool.input_schema for tool in await client.list_tools()}
        services = tools["create_statuspage_monitor"]["properties"]["service"]
        services = services["anyOf"][0]["enum"]
        assert {"statuspage/" + service for service in services} == {
            item.id for item in public_sources() if item.id.startswith("statuspage/")
        }
        magnitude = tools["create_earthquake_monitor"]["properties"]["min_magnitude"]
        assert (
            magnitude["minimum"],
            magnitude["maximum"],
            magnitude["multipleOf"],
            magnitude["default"],
        ) == (0, 10, 0.1, 4.5)
        for tool, config in [
            ("create_statuspage_monitor", {"service": "github"}),
            ("create_earthquake_monitor", {}),
        ]:
            result = await client.call_tool(
                tool, {"name": "example", **config, "preview": True}
            )
            assert result.data["config"]["every"] == "2m"
        assert not await server.get_plugin(CodeMonitors).list_monitors()
    disabled = build_server(tmp_path / "disabled.db", monitors=False)
    async with Client(disabled) as client:
        tools = {tool.name for tool in await client.list_tools()}
    assert not {name for name in tools if name.endswith("_monitor")}


@pytest.mark.parametrize(
    "value", [None, False, -0.1, 10.1, 4.51, "4.5", float("nan"), float("inf")]
)
def test_invalid_magnitude(value):
    with pytest.raises(ValueError):
        Definition.create(
            "bad", type="earthquake", config={"min_magnitude": value}, now=NOW
        )


@pytest.mark.parametrize(
    "source",
    [
        "earthquakes/-1",
        "earthquakes/10.1",
        "earthquakes/1.23",
        "earthquakes/1e0",
        "earthquakes/4.5/other",
        "status/https://example.org",
    ],
)
def test_invalid_catalog_source(source):
    with pytest.raises(ValueError):
        public_monitor(source)


@pytest.mark.parametrize(
    ("kind", "target", "legacy", "new_target"),
    [
        ("incidents", {"service": "github"}, "status/github", {"service": "vercel"}),
        ("earthquake", {"min_magnitude": 4.5}, "earthquakes/4.5", {"min_magnitude": 5}),
    ],
)
async def test_legacy_duplicate_and_cursor_semantics(
    tmp_path, kind, target, legacy, new_target
):
    path = tmp_path / "db"
    server = build_server(path)
    await server.get_plugin(CodeMonitors).create_monitor(
        "watch", type=kind, config=target
    )
    store = server._broker.store
    assert store.record(store.get("watch"), {}, previous=None, position="one", now=NOW)
    with pytest.raises(ValueError, match="watch"):
        await server.get_plugin(CodeMonitors).create_monitor(
            "old", type="catalog", config={"source": legacy}
        )
    await server.get_plugin(CodeMonitors).update_monitor(
        "watch", config={"every": "3d"}
    )
    await server.get_plugin(CodeMonitors).create_monitor(
        "old", type="catalog", config={"source": legacy}
    )
    server = build_server(path)
    store = server._broker.store
    assert store.position(store.get("watch")) == "one"
    saved = (server._broker.producer(feed) for feed in store.list_feeds())
    assert {getattr(producer, "every", None) for producer in saved} == {120, 259200}
    await server.get_plugin(CodeMonitors).update_monitor("watch", config=new_target)
    assert store.position(store.get("watch")) is None


@pytest.mark.parametrize(
    ("old", "new"),
    [("status/github", "statuspage/github"), ("earthquakes/4.5", "earthquake/4.5")],
)
def test_old_source_names_keep_their_name_and_progress(tmp_path, old, new):
    path = tmp_path / "db"
    store = SQLiteStore(path)
    # What earlier versions saved for --monitor.
    before = Definition(name=old, type="installed", config={"source": old})
    store.install([before])
    assert store.record(store.get(old), {}, previous=None, position="one", now=NOW)

    server = build_server(path, items=[public_monitor(old)])
    saved = server._broker.store.get(old)
    assert saved.id == before.id and saved.config["source"] == new
    assert saved.checkpoint_config == before.checkpoint_config == {"source": old}
    assert server._broker.store.position(saved) == "one"
    assert public_monitor(new).name == new
    with pytest.raises(ValueError, match=f"{new}.*named {old!r}"):
        build_server(path, items=[public_monitor(new)])


@pytest.mark.parametrize(
    ("threshold", "summary"), [(0, "all"), (2.5, "all"), (5, "4.5"), (10, "4.5")]
)
async def test_threshold_baseline_null_magnitudes_and_revisions(
    tmp_path, monkeypatch, threshold, summary
):
    reports = iter(
        [[None, threshold - 0.1], [threshold, None], [threshold + 0.1, threshold]]
    )

    def send(request):
        assert (
            str(request.url)
            == f"https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/{summary}_day.geojson"
        )
        values = next(reports)
        return httpx2.Response(
            200,
            json={
                "type": "FeatureCollection",
                "metadata": {"generated": next(serial), "count": len(values)},
                "features": [
                    {
                        "id": str(i),
                        "properties": {"mag": value, "place": None, "time": 1000},
                    }
                    for i, value in enumerate(values)
                ],
            },
        )

    serial = iter(range(1, 4))
    monkeypatch.setattr(
        catalog,
        "_client",
        lambda: httpx2.AsyncClient(transport=httpx2.MockTransport(send)),
    )
    server = build_server(tmp_path / "quakes.db", scheduler="local")
    await server.get_plugin(CodeMonitors).create_monitor(
        "quakes", type="earthquake", config={"min_magnitude": threshold, "every": "1m"}
    )
    source = server._broker.producer(server._broker.store.get("quakes"))
    assert isinstance(source, Monitor) and source.every == 60
    assert source.source_id == f"earthquake/{threshold:.1f}"
    baseline = await source.read(None)
    assert baseline and not baseline.events
    first = await source.read(baseline.cursor)
    assert first and list(first.events) == ["0"]
    second = await source.read(first.cursor)
    assert second and list(second.events) == ["1"]


async def test_status_service_is_fixed_and_scoped(tmp_path, monkeypatch):
    def send(request):
        assert str(request.url) == "https://www.githubstatus.com/api/v2/incidents.json"
        return httpx2.Response(200, json={"incidents": []})

    monkeypatch.setattr(
        catalog,
        "_client",
        lambda: httpx2.AsyncClient(transport=httpx2.MockTransport(send)),
    )
    server = build_server(tmp_path / "status.db", scheduler="local")
    with pytest.raises(ValueError, match="schema of create_statuspage_monitor"):
        await server.get_plugin(CodeMonitors).create_monitor(
            "watch", type="statuspage", config={"service": "https://example.org"}
        )
    await server.get_plugin(CodeMonitors).create_monitor(
        "watch", type="statuspage", config={"service": "github", "every": "10m"}
    )
    source = server._broker.producer(server._broker.store.get("watch"))
    assert isinstance(source, Monitor) and source.every == 600
    baseline = await source.read(None)
    assert baseline and not baseline.events


@pytest.mark.parametrize(
    "config", [{}, {"service": "github", "url": "https://status.example.com"}]
)
async def test_statuspage_takes_a_service_or_an_address(tmp_path, config):
    server = build_server(tmp_path / "status.db", scheduler="local")
    monitors = server.get_plugin(CodeMonitors)
    with pytest.raises(ValueError, match="either service or url"):
        await monitors.create_monitor("watch", type="statuspage", config=config)
    await monitors.create_monitor("watch", "statuspage", {"service": "github"})
    change = {"service": None, "url": "https://status.example.com"}
    changed = await monitors.update_monitor("watch", config=change)
    assert changed.config == {"url": "https://status.example.com", "every": "2m"}
