"""Unit tests of the config module."""

import runpy
import subprocess
import sys

import pytest

from dagster_hello_world import config

# Printed by `python -m dagster_hello_world.config`, in definition order.
CONSTANTS = [
    "PROJECT_NAME",
    "ROOT",
    "DATA_FOLDER",
    "CITIES_CSV",
    "IMAGES",
    "ASSET_GRAPH_PNG",
    "DUCKDB_PATH",
    "SQLITE_PATH",
    "DASHBOARD_PATH",
    "OPEN_METEO_URL",
    "ALERT_WEBHOOK_URL",
    "DAILY_VARIABLES",
    "FIRST_PARTITION_DATE",
    "GROUP_NAME",
    "DAILY_CRON",
]


def test_paths_are_fixed_constants() -> None:
    """The paths are not secrets, so they are plain constants and need no .env file."""
    assert config.DUCKDB_PATH == config.ROOT / "temp" / "dagster_hello_world.duckdb"
    assert config.SQLITE_PATH == config.DATA_FOLDER / "city_facts.sqlite"
    assert config.DASHBOARD_PATH == config.ROOT / "output" / "weather_dashboard.html"
    assert config.OPEN_METEO_URL == "https://archive-api.open-meteo.com/v1/archive"


def test_config_loads_without_a_dotenv_file(tmp_path) -> None:
    """There is no .env any more: a project folder without one is not an error."""
    code = (
        "import sys; from dagster_hello_world import config; "
        "print(hasattr(config, '_load_local_settings'), hasattr(config, 'ENV'), "
        "'dotenv' in sys.modules)"
    )
    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=tmp_path,
        env={"PATH": ""},
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.stdout.strip() == "False False False"


def test_webhook_url_is_empty_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """No alerts are sent unless ALERT_WEBHOOK_URL is set in the shell environment."""
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    assert runpy.run_module("dagster_hello_world.config")["ALERT_WEBHOOK_URL"] == ""


def test_webhook_url_comes_from_the_shell_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://hooks.example.com/secret-token")
    assert (
        runpy.run_module("dagster_hello_world.config")["ALERT_WEBHOOK_URL"]
        == "https://hooks.example.com/secret-token"
    )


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
