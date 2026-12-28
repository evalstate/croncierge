"""Public feed instances own their cadence and checkpoint independently."""

from datetime import UTC, datetime

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from support import build_server, sent

from croncierge import CodeMonitors, Event, public_monitor
from croncierge.definitions import Definition

NOW = datetime(2026, 12, 25, tzinfo=UTC)


async def test_public_forms_and_preview_are_offline(tmp_path, monkeypatch):
    def offline():
        pytest.fail("Discovery and preview must not poll")

    monkeypatch.setattr("croncierge.catalog._client", offline)
    server = build_server(tmp_path / "feeds.db")
    async with Client(server) as host:
        tools = {tool.name: tool.input_schema for tool in await host.list_tools()}
        for family, field, value, default in [
            ("pypi", "package", "New_Package.Name", "5m"),
            ("github", "repository", "PrefectHQ/fastmcp", "20m"),
        ]:
            tool = f"create_{family}_monitor"
            form = tools[tool]
            assert set(form["required"]) == {"name", field}
            assert form["properties"][field]["examples"]
            assert form["properties"]["every"]["default"] == default
            result = await host.call_tool(
                tool, {"name": "preview", field: value, "preview": True}
            )
            if family == "github":
                assert result.data["config"][field] == "prefecthq/fastmcp"
            assert result.data["config"]["every"] == default
        assert not (await host.call_tool("list_code_monitors", {})).data


async def test_named_instances_and_legacy_aliases(tmp_path):
    server = build_server(tmp_path / "feeds.db")
    await server.get_plugin(CodeMonitors).create_monitor(
        "quick", type="pypi", config={"package": "FastMCP", "every": "10m"}
    )
    await server.get_plugin(CodeMonitors).create_monitor(
        "slow", type="catalog", config={"source": "fastmcp", "every": "3d"}
    )
    assert [
        each.name for each in await server.get_plugin(CodeMonitors).list_monitors()
    ] == ["quick", "slow"]
    with pytest.raises(ValueError, match="slow"):
        await server.get_plugin(CodeMonitors).update_monitor(
            "quick", config={"every": "72h"}
        )
    assert (await server.get_plugin(CodeMonitors).get_monitor("quick")).config[
        "every"
    ] == "10m"
    with pytest.raises(ValueError, match="quick"):
        await server.get_plugin(CodeMonitors).create_monitor(
            "copy", type="catalog", config={"source": "pypi/fastmcp", "every": "10m"}
        )


@pytest.mark.parametrize(
    ("kind", "config", "seconds"),
    [
        ("pypi", {"package": "Dagster", "every": "3d"}, 259200),
        ("pypi", {"package": "a" * 200}, 300),
        ("github", {"repository": "a" * 39 + "/" + "b" * 100}, 1200),
        ("github", {"repository": "PrefectHQ/fastmcp", "every": "30m"}, 1800),
        ("catalog", {"source": "status/github", "every": "1m"}, 60),
        ("catalog", {"source": "earthquakes/4.5"}, 120),
    ],
)
async def test_polling_interval_survives_restart(tmp_path, kind, config, seconds):
    path = tmp_path / "feeds.db"
    await (
        build_server(path)
        .get_plugin(CodeMonitors)
        .create_monitor("watch", type=kind, config=config)
    )
    server = build_server(path)
    broker = server._broker
    producer = broker.producer(broker.store.get("watch"))
    assert producer is not None and getattr(producer, "every", None) == seconds


async def test_edit_interval_preserves_position_and_event_namespace(tmp_path):
    server = build_server(tmp_path / "feeds.db")
    store = server._broker.store
    await server.get_plugin(CodeMonitors).create_monitor(
        "project", type="pypi", config={"package": "Demo...Name"}
    )
    original = store.get("project")
    assert original.config["package"] == "demo-name"
    event = Event(name="project", type="pypi.release", payload={"version": "1.0.0"})
    assert store.record(original, {"1": event}, previous=None, position="one", now=NOW)
    await server.get_plugin(CodeMonitors).update_monitor(
        "project", config={"package": "DEMO_name", "every": "1m"}
    )
    edited = store.get("project")
    assert store.position(edited) == "one"
    assert not store.record(original, {}, previous="one", position="stale", now=NOW)
    assert store.record(edited, {"1": event}, previous="one", position="two", now=NOW)
    await server.get_plugin(CodeMonitors).update_monitor(
        "project", config={"package": "other"}
    )
    changed = store.get("project")
    assert store.position(changed) is None
    assert store.record(changed, {"1": event}, previous=None, position="new", now=NOW)
    first, repeated, other = (event.event_id for event in sent(store))
    assert first == repeated != other


@pytest.mark.parametrize(
    "source",
    [
        "github/owner/..",
        "github/owner/.",
        "github/a--b/repo",
        "github/owner/r?ref=1",
        "github/@token/repo",
        "github/owner/a/b",
        "github/owner/%2e%2e",
        "github/K/repo",
        "pypi/-name",
        "pypi/name_",
        "pypi/a\n",
        "pypi/https://example.org",
        "pypi/a@b",
        "pypi/fıle",
    ],
)
def test_invalid_source_cannot_be_requested_by_alias_or_directly(source):
    family, _, target = source.partition("/")
    field = "package" if family == "pypi" else "repository"
    with pytest.raises(ValueError):
        public_monitor(source)
    with pytest.raises(ValueError):
        Definition.create("bad", type=family, config={field: target}, now=NOW)
    with pytest.raises(ValueError):
        Definition.create("bad", type="catalog", config={"source": source}, now=NOW)


@pytest.mark.parametrize(
    "every", ["0m", "59s", "1.5h", "-3d", "366d", "9999999m", "1m\n", 60, True]
)
def test_invalid_intervals(every):
    with pytest.raises(ValueError):
        Definition.create(
            "bad", type="pypi", config={"package": "fastmcp", "every": every}, now=NOW
        )


async def test_disabled_catalog_blocks_saved_and_new_sources(tmp_path):
    path = tmp_path / "feeds.db"
    await (
        build_server(path)
        .get_plugin(CodeMonitors)
        .create_monitor("project", type="pypi", config={"package": "dagster"})
    )
    server = build_server(path, monitors=False)
    async with Client(server) as host:
        tools = {tool.name for tool in await host.list_tools()}
        assert {
            "create_pypi_monitor",
            "create_github_monitor",
            "create_catalog_monitor",
        }.isdisjoint(tools)
        [saved] = server._broker.store.list_feeds()
        assert "--enable pypi" in server._broker.load_error(saved)
        with pytest.raises(ToolError):
            await host.call_tool(
                "create_github_monitor",
                {"name": "other", "repository": "a/b"},
            )


async def test_exact_source_does_not_return_prefix_matches(tmp_path):
    server = build_server(tmp_path / "feeds.db")
    await server.get_plugin(CodeMonitors).create_monitor(
        "httpx2", type="pypi", config={"package": "httpx2"}
    )
    with pytest.raises(ValueError, match="is named 'pypi/httpx'"):
        await server.get_plugin(CodeMonitors).get_monitor("pypi/httpx")


def test_pypi_numeric_releases_and_legacy_cursor_upgrade():
    import json

    from croncierge.releases import _Cursor, _parse_index

    def index(serial, versions):
        return json.dumps(
            {
                "name": "django",
                "meta": {"_last-serial": serial},
                "files": [
                    {"filename": f"django-{v}.tar.gz", "upload-time": NOW.isoformat()}
                    for v in versions
                ],
            }
        ).encode()

    previous = _Cursor.model_validate_json('{"serial":1,"etag":null,"seen":["5.2.0"]}')
    old = ["5.2.0", "5.2.1", "6.0", "1!2.3.4", "2.3.4.5"]
    transition = _parse_index("django", previous, index(2, old), None)
    assert transition is not None
    assert list(transition.events) == ["5.2.1"]
    new = [
        "7",
        "6.1",
        "6.2.0.1",
        "2!3.0",
        "7.1a1",
        "7.2.dev0",
        "7.3.post1",
        "7.3+local",
    ]
    batch = _parse_index(
        "django",
        _Cursor.model_validate_json(transition.cursor),
        index(3, old + new),
        None,
    )
    assert batch is not None
    assert {
        version: getattr(event, "kind", None) for version, event in batch.events.items()
    } == {
        "7": "major",
        "6.1": "minor",
        "6.2.0.1": "patch",
        "2!3.0": "major",
    }


def test_prerelease_only_baseline_reports_first_stable_release():
    import json

    from croncierge.releases import _Cursor, _parse_index

    def index(serial, filename, *, yanked=False):
        return json.dumps(
            {
                "name": "new-project",
                "meta": {"_last-serial": serial},
                "files": [
                    {
                        "filename": filename,
                        "upload-time": NOW.isoformat(),
                        "yanked": yanked,
                    }
                ],
            }
        ).encode()

    def read(previous, serial, filename):
        cursor = _Cursor.model_validate_json(previous.cursor) if previous else None
        return _parse_index(
            "new-project", cursor, index(serial, filename), f'"{serial}"'
        )

    for invalid in [
        "other-1.0rc1.tar.gz",
        "new_project-nonsense.tar.gz",
        "new_project-1.0rc1.exe",
    ]:
        with pytest.raises(ValueError, match="no usable releases"):
            read(None, 1, invalid)
    with pytest.raises(ValueError, match="no usable releases"):
        _parse_index(
            "new-project",
            None,
            index(1, "new_project-1.0rc1.tar.gz", yanked=True),
            None,
        )
    first = read(None, 1, "new_project-1.0.dev1.tar.gz")
    assert first and not first.events
    rc = read(first, 2, "new_project-1.0rc1-py3-none-any.whl")
    assert rc and not rc.events
    assert _Cursor.model_validate_json(rc.cursor).etag == '"2"'
    stable = read(rc, 3, "new_project-1.0.tar.gz")
    assert stable and list(stable.events) == ["1.0"]
    repeat = read(stable, 4, "new_project-1.0-py3-none-any.whl")
    assert repeat and not repeat.events
    with pytest.raises(ValueError, match="no usable releases"):
        read(repeat, 5, "new_project-2.0rc1.tar.gz")
