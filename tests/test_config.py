"""Unit tests of the config module."""

import os
import runpy
from pathlib import Path

import pytest

from dagster_hello_world import config

# Printed by `python -m dagster_hello_world.config`, in definition order.
CONSTANTS = [
    "PROJECT_NAME",
    "ROOT",
    "DATA",
    "CITIES_CSV",
    "IMAGES",
    "ASSET_GRAPH_PNG",
    "ENV",
    "DUCKDB_PATH",
    "SQLITE_PATH",
    "DASHBOARD_PATH",
    "OPEN_METEO_URL",
    "ALERT_WEBHOOK_URL",
    "DAILY_VARIABLES",
    "FIRST_PARTITION_DATE",
    "GROUP_NAME",
    "SCHEDULE_HOUR_UTC",
]


def test_load_local_settings_raises_without_env_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A missing .env is an error, so a wrong setup is noticed straight away."""
    monkeypatch.setattr(config, "ROOT", tmp_path)
    with pytest.raises(Exception, match=r"Error: \.env was not found in the project folder"):
        config._load_local_settings()


def test_load_local_settings_loads_env_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    (tmp_path / ".env").write_text("DAGSTER_HELLO_WORLD_TEST=from_file\n", encoding="utf-8")
    monkeypatch.setattr(config, "ROOT", tmp_path)
    monkeypatch.delenv("DAGSTER_HELLO_WORLD_TEST", raising=False)
    config._load_local_settings()
    # Remove the variable again, so it does not leak into the other tests
    assert os.environ.pop("DAGSTER_HELLO_WORLD_TEST") == "from_file"


def test_process_environment_wins_over_env_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    (tmp_path / ".env").write_text("DAGSTER_HELLO_WORLD_TEST=from_file\n", encoding="utf-8")
    monkeypatch.setattr(config, "ROOT", tmp_path)
    monkeypatch.setenv("DAGSTER_HELLO_WORLD_TEST", "from_process")
    config._load_local_settings()
    assert os.environ["DAGSTER_HELLO_WORLD_TEST"] == "from_process"


def test_duckdb_path_is_inside_the_project_by_default() -> None:
    assert config.DUCKDB_PATH.is_absolute()
    assert config.ROOT in config.DUCKDB_PATH.parents


def test_sqlite_path_is_the_committed_source_file_by_default() -> None:
    assert config.SQLITE_PATH.is_absolute()
    assert config.SQLITE_PATH == config.DATA / "city_facts.sqlite"


def test_webhook_url_is_empty_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """No alerts are sent unless ALERT_WEBHOOK_URL is set."""
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    assert runpy.run_module("dagster_hello_world.config")["ALERT_WEBHOOK_URL"] == ""


def test_dashboard_path_is_inside_the_project_by_default() -> None:
    assert config.DASHBOARD_PATH.is_absolute()
    assert config.ROOT in config.DASHBOARD_PATH.parents


def test_python_dash_m_prints_constants(capsys: pytest.CaptureFixture[str]) -> None:
    """python -m dagster_hello_world.config prints each constant's name and value."""
    runpy.run_module("dagster_hello_world.config", run_name="__main__")
    lines = capsys.readouterr().out.splitlines()
    # The webhook URL can contain a secret token, so only whether it is set is printed
    expected = [
        f"ALERT_WEBHOOK_URL is set = {bool(config.ALERT_WEBHOOK_URL)}"
        if name == "ALERT_WEBHOOK_URL"
        else f"{name} = {getattr(config, name)!r}"
        for name in CONSTANTS
    ]
    assert lines == expected


def test_python_dash_m_does_not_print_the_webhook_url(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://hooks.example.com/secret-token")
    runpy.run_module("dagster_hello_world.config", run_name="__main__")
    output = capsys.readouterr().out
    assert "ALERT_WEBHOOK_URL is set = True" in output
    assert "secret-token" not in output
