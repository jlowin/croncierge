"""Check the developer launchers without requiring Node or opening a browser."""

import os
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


@pytest.mark.parametrize("target", ["docs", "dagster"])
def test_installed_wheel_points_to_checkout(tmp_path, monkeypatch, capsys, target):
    monkeypatch.setattr(
        cli, "__file__", str(tmp_path / "site-packages/croncierge/cli.py")
    )
    monkeypatch.chdir(tmp_path)
    with pytest.raises(SystemExit) as exc:
        invoke(monkeypatch, target)
    assert exc.value.code == 2
    assert f"uv run croncierge dev {target}" in capsys.readouterr().err


def test_missing_uv_explains_dagster_prerequisite(monkeypatch, capsys):
    monkeypatch.setattr(cli.shutil, "which", lambda _: None)
    with pytest.raises(SystemExit) as exc:
        invoke(monkeypatch, "dagster")
    assert exc.value.code == 2
    assert "Install uv to run the Dagster preview" in capsys.readouterr().err


def test_dagster_preview_requires_supported_python(monkeypatch, capsys):
    monkeypatch.setattr(cli.shutil, "which", lambda cmd: f"/bin/{cmd}")
    monkeypatch.setattr(sys, "version_info", (3, 15))
    with pytest.raises(SystemExit) as exc:
        invoke(monkeypatch, "dagster")
    assert exc.value.code == 2
    assert "Use Python 3.11–3.14 for the Dagster preview" in capsys.readouterr().err


@pytest.mark.skipif(os.name != "posix", reason="POSIX process replacement")
def test_dagster_preview_passes_flags_to_an_isolated_uv_run(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(cli.shutil, "which", lambda cmd: f"/bin/{cmd}")

    def launch(executable, command):
        assert Path.cwd() == ROOT
        assert executable == "/bin/uv"
        assert command == [
            "/bin/uv",
            "run",
            "--locked",
            "--isolated",
            "--no-dev",
            "--extra",
            "dagster",
            "--with",
            f"dagster-dg-cli=={cli.DAGSTER}",
            "--with",
            f"dagster-webserver=={cli.DAGSTER}",
            "python",
            "-m",
            "examples.dagster_preview",
            "--no-open",
        ]
        raise SystemExit(0)

    monkeypatch.setattr(cli.os, "execv", launch)
    with pytest.raises(SystemExit) as exc:
        invoke(monkeypatch, "dagster", "--no-open")
    assert exc.value.code == 0


def test_developer_command_propagates_failure(tmp_path):
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "croncierge.cli",
            "dev",
            "demo",
            "--once",
            "--delay",
            "0",
        ],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 2
    assert "Use a delay of 2 to 120 seconds" in result.stderr


@pytest.mark.skipif(os.name != "posix", reason="POSIX process replacement")
def test_demo_inherits_the_terminal_and_keeps_the_note_intact(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)

    def run_demo(executable, command):
        assert Path.cwd() == ROOT
        assert executable == sys.executable
        assert command == [
            sys.executable,
            str(ROOT / "demo.py"),
            "--no-open",
            "--note",
            "Review build 24",
        ]
        raise SystemExit(0)

    monkeypatch.setattr(cli.os, "execv", run_demo)
    with pytest.raises(SystemExit) as exc:
        invoke(monkeypatch, "demo", "--no-open", "--note", "Review build 24")
    assert exc.value.code == 0


def test_mintlify_exit_status_reaches_the_cli(monkeypatch):
    monkeypatch.setattr(cli.shutil, "which", lambda command: f"/bin/{command}")
    monkeypatch.setattr(
        cli.subprocess,
        "run",
        lambda command, **kwargs: subprocess.CompletedProcess(command, 7),
    )
    with pytest.raises(SystemExit) as exc:
        invoke(monkeypatch, "docs")
    assert exc.value.code == 7
