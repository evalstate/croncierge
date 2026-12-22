"""Check the developer launchers without requiring Node or opening a browser."""

import subprocess
import sys
from pathlib import Path

import pytest

from croncierge import cli

ROOT = Path(__file__).resolve().parents[1]


def invoke(monkeypatch, *args):
    monkeypatch.setattr(sys, "argv", ["croncierge", "dev", *args])
    cli.main()


def test_mintlify_runs_in_docs_from_any_directory(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CRONCIERGE_TOKEN", "unused")
    calls = []
    monkeypatch.setattr(cli.shutil, "which", lambda cmd: f"/bin/{cmd}")

    def launch(command, *, cwd, env, check):
        assert "CRONCIERGE_TOKEN" not in env
        calls.append((command, cwd))
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(cli.subprocess, "run", launch)
    invoke(monkeypatch, "docs", "--no-open")
    [(command, cwd)] = calls
    assert cwd == ROOT / "docs"
    assert (cwd / "docs.json").is_file()
    assert command == [
        "/bin/npx",
        "--yes",
        cli.MINT,
        "dev",
        "--no-telemetry",
        "--no-open",
    ]
    assert not list(tmp_path.iterdir())


def test_missing_node_explains_prerequisite(monkeypatch, capsys):
    monkeypatch.setattr(cli.shutil, "which", lambda _: None)
    with pytest.raises(SystemExit) as exc:
        invoke(monkeypatch, "docs")
    assert exc.value.code == 2
    assert "Node.js" in capsys.readouterr().err


def test_installed_wheel_points_to_checkout(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(
        cli, "__file__", str(tmp_path / "site-packages/croncierge/cli.py")
    )
    monkeypatch.chdir(tmp_path)
    with pytest.raises(SystemExit) as exc:
        invoke(monkeypatch, "docs")
    assert exc.value.code == 2
    assert "uv run croncierge dev docs" in capsys.readouterr().err


def test_developer_command_propagates_failure(monkeypatch):
    def fail(command, *, cwd, env, check):
        assert cwd == ROOT
        assert command == [
            sys.executable,
            str(ROOT / "demo.py"),
            "--note",
            "Review build 24",
        ]
        return subprocess.CompletedProcess(command, 7)

    monkeypatch.setattr(cli.subprocess, "run", fail)
    with pytest.raises(SystemExit) as exc:
        invoke(monkeypatch, "demo", "--note", "Review build 24")
    assert exc.value.code == 7
