"""End-to-end test: the definitions that `dg dev` loads materialize every asset.

Uses a temporary DuckDB file, a temporary copy of the SQLite file and a temporary dashboard, and
answers the Open-Meteo calls with a canned response, so it needs no network.
"""

import io
import json
import runpy
import shutil
import sqlite3
import urllib.request
from datetime import date, timedelta
from pathlib import Path
from typing import cast

import dagster as dg
import pytest

from dagster_hello_world import config
from dagster_hello_world.definitions import defs as load_definitions


@pytest.fixture
def fake_open_meteo(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Answer every Open-Meteo call with one value per day of the requested range."""
    requested: list[str] = []

    def urlopen(url: str, timeout: float) -> io.BytesIO:
        requested.append(url)
        query = dict(pair.split("=") for pair in url.split("?", 1)[1].split("&"))
        first = date.fromisoformat(query["start_date"])
        last = date.fromisoformat(query["end_date"])
        days = [(first + timedelta(days=n)).isoformat() for n in range((last - first).days + 1)]
        payload = {
            "daily": {
                "time": days,
                "temperature_2m_max": [10.0 + n for n in range(len(days))],
                "temperature_2m_min": [2.0 + n for n in range(len(days))],
                "precipitation_sum": [1.0 for _ in days],
            }
        }
        return io.BytesIO(json.dumps(payload).encode("utf-8"))

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    return requested


def test_the_real_definitions_materialize_every_asset_and_pass_the_checks(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    dashboard_path: Path,
    fake_open_meteo: list[str],
) -> None:
    # Real resources, pointed at temporary files
    duckdb_path = tmp_path / "smoke.duckdb"
    sqlite_path = tmp_path / "city_facts.sqlite"
    shutil.copy(config.SQLITE_PATH, sqlite_path)
    monkeypatch.setattr(config, "DUCKDB_PATH", duckdb_path)
    monkeypatch.setattr(config, "SQLITE_PATH", sqlite_path)

    loaded = load_definitions()
    # The resources read the paths from config when the definitions load, so load after patching
    # dg.materialize takes assets, not a Definitions object, so pass the ones it loaded
    assets = cast("list[dg.AssetsDefinition]", list(loaded.assets or []))
    result = dg.materialize(
        [*assets, *(loaded.asset_checks or [])],
        resources=loaded.resources,
        partition_key="2026-11-02",
    )

    assert result.success
    materialized = {
        event.asset_key.to_user_string()
        for event in result.get_asset_materialization_events()
        if event.asset_key
    }
    assert materialized == {
        "cities",
        "city_facts",
        "raw_weather",
        "daily_weather",
        "city_summary",
        "weather_dashboard",
    }
    checks = result.get_asset_check_evaluations()
    assert len(checks) == 3
    assert all(check.passed for check in checks)
    assert duckdb_path.exists()
    assert dashboard_path.exists()
    assert fake_open_meteo
    # `with sqlite3.connect(...)` only ends the transaction, so close the connection explicitly
    connection = sqlite3.connect(sqlite_path)
    try:
        assert connection.execute("SELECT count(*) FROM city_facts").fetchone()[0] == 5
    finally:
        connection.close()


def test_running_the_file_runs_the_smoke_test(capsys: pytest.CaptureFixture[str]) -> None:
    """python tests/test_smoke.py runs the smoke test and exits with 0."""
    with pytest.raises(SystemExit) as exit_info:
        runpy.run_path(__file__, run_name="__main__")
    assert exit_info.value.code == 0
    assert "1 passed" in capsys.readouterr().out


if __name__ == "__main__":
    # Run only the smoke test: running this file again would call this block again
    raise SystemExit(pytest.main([__file__, "-k", "not running_the_file"]))
