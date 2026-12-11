"""Unit tests of the DuckDB, SQLite and Open-Meteo resources."""

import io
import json
import runpy
import sqlite3
import urllib.request
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest

from dagster_hello_world.defs.resources import (
    DuckDBResource,
    OpenMeteoResource,
    SQLiteResource,
    Weather,
)


def test_duckdb_connect_creates_the_folder_and_the_file(tmp_path: Path) -> None:
    database = tmp_path / "new_folder" / "test.duckdb"
    with DuckDBResource(path=str(database)).connect() as connection:
        connection.execute("CREATE TABLE numbers AS SELECT 1 AS n")
    assert database.is_file()


def test_duckdb_data_is_kept_between_connections(tmp_path: Path) -> None:
    resource = DuckDBResource(path=str(tmp_path / "test.duckdb"))
    with resource.connect() as connection:
        connection.execute("CREATE TABLE numbers AS SELECT 1 AS n")
    with resource.connect() as connection:
        assert connection.execute("SELECT n FROM numbers").fetchall() == [(1,)]


def test_duckdb_connect_closes_the_connection(tmp_path: Path) -> None:
    """DuckDB allows one writer, so the file must be free for the next asset."""
    resource = DuckDBResource(path=str(tmp_path / "test.duckdb"))
    with resource.connect() as connection:
        pass
    with pytest.raises(Exception, match="closed"):
        connection.execute("SELECT 1")


def fake_urlopen(payload: dict, requested: list[str]):
    """Return a urlopen replacement that serves the payload and remembers the URL."""

    def urlopen(url: str, timeout: float):
        requested.append(url)
        return io.BytesIO(json.dumps(payload).encode("utf-8"))

    return urlopen


def write_numbers_sqlite(path: Path) -> None:
    connection = sqlite3.connect(path)
    connection.execute("CREATE TABLE numbers (n INTEGER)")
    connection.execute("INSERT INTO numbers VALUES (1)")
    connection.commit()
    connection.close()


def test_sqlite_connect_reads_the_file(tmp_path: Path) -> None:
    database = tmp_path / "city_facts.sqlite"
    write_numbers_sqlite(database)
    with SQLiteResource(path=str(database)).connect() as connection:
        assert connection.execute("SELECT n FROM numbers").fetchall() == [(1,)]


def test_sqlite_connect_closes_the_connection(tmp_path: Path) -> None:
    database = tmp_path / "city_facts.sqlite"
    write_numbers_sqlite(database)
    resource = SQLiteResource(path=str(database))
    with resource.connect() as connection:
        pass
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        connection.execute("SELECT 1")


def test_fetch_day_asks_for_one_day_and_reads_the_values(monkeypatch: pytest.MonkeyPatch) -> None:
    payload = {
        "daily": {
            "time": ["2026-11-20"],
            "temperature_2m_max": [6.3],
            "temperature_2m_min": [1.0],
            "precipitation_sum": [0.1],
        }
    }
    requested: list[str] = []
    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen(payload, requested))

    weather = OpenMeteoResource(url="https://example.com/archive").fetch_day(
        latitude=53.2, longitude=6.57, day="2026-11-20"
    )

    assert weather == Weather(temperature_max=6.3, temperature_min=1.0, precipitation=0.1)
    url = urlparse(requested[0])
    assert f"{url.scheme}://{url.netloc}{url.path}" == "https://example.com/archive"
    query = parse_qs(url.query)
    assert query["latitude"] == ["53.2"]
    assert query["longitude"] == ["6.57"]
    assert query["start_date"] == query["end_date"] == ["2026-11-20"]
    assert query["daily"] == ["temperature_2m_max,temperature_2m_min,precipitation_sum"]
    assert query["timezone"] == ["UTC"]


def test_fetch_day_keeps_missing_values_as_none(monkeypatch: pytest.MonkeyPatch) -> None:
    """The API sends null when it has no data yet. The raw layer keeps it, a check reports it."""
    payload = {
        "daily": {
            "time": ["2026-11-20"],
            "temperature_2m_max": [None],
            "temperature_2m_min": [None],
            "precipitation_sum": [None],
        }
    }
    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen(payload, []))

    weather = OpenMeteoResource(url="https://example.com").fetch_day(53.2, 6.57, "2026-11-20")

    assert weather == Weather(None, None, None)


def test_python_dash_m_fetches_one_day(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    payload = {
        "daily": {
            "time": ["2026-11-20"],
            "temperature_2m_max": [6.3],
            "temperature_2m_min": [1.0],
            "precipitation_sum": [0.1],
        }
    }
    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen(payload, []))

    runpy.run_module("dagster_hello_world.defs.resources", run_name="__main__")

    output = capsys.readouterr().out
    assert "Weather(temperature_max=6.3, temperature_min=1.0, precipitation=0.1)" in output
    assert "Groningen" in output
