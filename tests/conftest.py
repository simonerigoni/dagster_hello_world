"""Fixtures shared by the tests. None of them needs the internet or the real DuckDB file."""

import sqlite3
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path

import dagster as dg
import pytest

from dagster_hello_world import config
from dagster_hello_world.defs.assets import (
    cities,
    city_facts,
    city_summary,
    daily_weather,
    raw_weather,
    weather_dashboard,
)
from dagster_hello_world.defs.checks import all_checks
from dagster_hello_world.defs.resources import (
    DuckDBResource,
    OpenMeteoResource,
    SQLiteResource,
    Weather,
)

ASSETS = [cities, city_facts, raw_weather, daily_weather, city_summary, weather_dashboard]


class FakeOpenMeteo(OpenMeteoResource):
    """The API without the internet: the temperatures depend on the latitude, so cities differ."""

    url: str = "https://example.com"
    missing_temperatures: bool = False

    def fetch_days(
        self, latitude: float, longitude: float, first_day: str, last_day: str
    ) -> dict[str, Weather]:
        FETCHED.append((latitude, first_day, last_day))
        weather = Weather(None, None, 0.0)
        if not self.missing_temperatures:
            weather = Weather(latitude / 2, latitude / 4, 1.0)
        days = days_between(first_day, last_day)
        return dict.fromkeys(days, weather)


def days_between(first_day: str, last_day: str) -> list[str]:
    """Every day from the first to the last, as YYYY-MM-DD."""
    first, last = date.fromisoformat(first_day), date.fromisoformat(last_day)
    return [(first + timedelta(days=n)).isoformat() for n in range((last - first).days + 1)]


# What the fake API was asked: (latitude, first day, last day) for every call
FETCHED: list[tuple[float, str, str]] = []


@pytest.fixture
def dashboard_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A temporary report file, so the tests never write to the real output/ folder."""
    path = tmp_path / "output" / "weather_dashboard.html"
    monkeypatch.setattr(config, "DASHBOARD_PATH", path)
    return path


@pytest.fixture
def database(tmp_path: Path) -> DuckDBResource:
    return DuckDBResource(path=str(tmp_path / "test.duckdb"))


@pytest.fixture
def cities_csv(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Two cities, so the expected numbers are easy to read."""
    csv = tmp_path / "cities.csv"
    csv.write_text(
        "name,country,latitude,longitude\nAlpha,Italy,40.0,10.0\nBeta,Norway,60.0,11.0\n",
        encoding="utf-8",
    )
    monkeypatch.setattr("dagster_hello_world.config.CITIES_CSV", csv)
    return csv


@pytest.fixture
def sqlite(tmp_path: Path) -> SQLiteResource:
    """Population and elevation of the two test cities."""
    path = tmp_path / "city_facts.sqlite"
    connection = sqlite3.connect(path)
    connection.execute(
        "CREATE TABLE city_facts (city TEXT, country TEXT, population INTEGER, elevation INTEGER)"
    )
    connection.executemany(
        "INSERT INTO city_facts VALUES (?, ?, ?, ?)",
        [("Alpha", "Italy", 100_000, 50), ("Beta", "Norway", 200_000, 15)],
    )
    connection.commit()
    connection.close()
    return SQLiteResource(path=str(path))


@pytest.fixture
def materialize_weather(
    database: DuckDBResource, cities_csv: Path, sqlite: SQLiteResource, dashboard_path: Path
) -> Callable[..., dg.ExecuteInProcessResult]:
    """Materialize the assets and their checks for one day, or for a range with `last_day`."""

    def materialize(
        first_day: str = "2026-11-02",
        last_day: str | None = None,
        open_meteo: OpenMeteoResource | None = None,
    ) -> dg.ExecuteInProcessResult:
        resources = {
            "database": database,
            "sqlite": sqlite,
            "open_meteo": open_meteo or FakeOpenMeteo(),
        }
        if last_day is None:
            return dg.materialize(
                [*ASSETS, *all_checks], partition_key=first_day, resources=resources
            )
        # These are the tags Dagster puts on the run of a single-run backfill
        tags = {
            "dagster/asset_partition_range_start": first_day,
            "dagster/asset_partition_range_end": last_day,
        }
        return dg.materialize([*ASSETS, *all_checks], tags=tags, resources=resources)

    return materialize
