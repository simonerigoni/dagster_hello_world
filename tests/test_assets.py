"""Tests of the assets, run against a temporary DuckDB file, a SQLite file and a fake API."""

import csv
import runpy
import subprocess
import sys
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path

import dagster as dg
import pytest

from dagster_hello_world import config
from dagster_hello_world.defs.assets import cities, city_summary, raw_weather
from dagster_hello_world.defs.resources import DuckDBResource
from tests.conftest import FETCHED

Materialize = Callable[..., dg.ExecuteInProcessResult]


def metadata_of(result: dg.ExecuteInProcessResult, asset: str) -> dict:
    """The metadata of the first materialization of an asset, as plain values."""
    event = result.asset_materializations_for_node(asset)[0]
    return {name: value.value for name, value in event.metadata.items()}


def query(database: DuckDBResource, sql: str) -> list[tuple]:
    with database.connect() as connection:
        return connection.execute(sql).fetchall()


def test_committed_cities_file_has_the_expected_columns_and_cities() -> None:
    with config.CITIES_CSV.open(encoding="utf-8") as file:
        rows = list(csv.DictReader(file))
    assert list(rows[0]) == ["name", "country", "latitude", "longitude"]
    names = {row["name"] for row in rows}
    countries = {row["country"] for row in rows}
    assert "Groningen" in names
    assert "Italy" in countries


def test_all_assets_materialize(materialize_weather: Materialize) -> None:
    assert materialize_weather().success


def test_cities_loads_the_csv(materialize_weather: Materialize, database: DuckDBResource) -> None:
    result = materialize_weather()
    assert query(database, "SELECT name, country FROM cities ORDER BY name") == [
        ("Alpha", "Italy"),
        ("Beta", "Norway"),
    ]
    assert metadata_of(result, "cities")["row_count"] == 2


def test_raw_weather_has_one_row_per_city_and_day(
    materialize_weather: Materialize, database: DuckDBResource
) -> None:
    materialize_weather("2026-11-02")
    assert query(
        database,
        "SELECT city, CAST(day AS VARCHAR), temperature_max FROM raw_weather ORDER BY city",
    ) == [("Alpha", "2026-11-02", 20.0), ("Beta", "2026-11-02", 30.0)]


def test_running_a_day_again_replaces_it(
    materialize_weather: Materialize, database: DuckDBResource
) -> None:
    materialize_weather("2026-11-02")
    materialize_weather("2026-11-02")
    assert query(database, "SELECT count(*) FROM raw_weather") == [(2,)]


def test_a_range_of_days_runs_in_one_run(
    materialize_weather: Materialize, database: DuckDBResource
) -> None:
    result = materialize_weather("2026-11-02", "2026-11-04")
    assert result.success
    assert query(database, "SELECT count(DISTINCT day) FROM raw_weather") == [(3,)]
    assert metadata_of(result, "raw_weather")["row_count"] == 6


def test_a_backfill_asks_the_api_once_per_city_for_all_its_days(
    materialize_weather: Materialize,
) -> None:
    FETCHED.clear()
    materialize_weather("2026-11-02", "2026-11-04")
    assert FETCHED == [(40.0, "2026-11-02", "2026-11-04"), (60.0, "2026-11-02", "2026-11-04")]


def test_daily_weather_adds_the_country_and_the_average(
    materialize_weather: Materialize, database: DuckDBResource
) -> None:
    materialize_weather("2026-11-02")
    assert query(
        database,
        "SELECT city, country, temperature_max, temperature_min, temperature_avg, precipitation "
        "FROM daily_weather ORDER BY city",
    ) == [
        ("Alpha", "Italy", 20.0, 10.0, 15.0, 1.0),
        ("Beta", "Norway", 30.0, 15.0, 22.5, 1.0),
    ]


def test_city_facts_copies_the_sqlite_table(
    materialize_weather: Materialize, database: DuckDBResource
) -> None:
    result = materialize_weather()
    assert query(
        database,
        "SELECT city, country, population, elevation FROM city_facts ORDER BY city",
    ) == [
        ("Alpha", "Italy", 100_000, 50),
        ("Beta", "Norway", 200_000, 15),
    ]
    assert metadata_of(result, "city_facts")["row_count"] == 2


def test_city_summary_has_one_row_per_city(
    materialize_weather: Materialize, database: DuckDBResource
) -> None:
    materialize_weather("2026-11-02", "2026-11-03")
    assert query(
        database,
        "SELECT city, days, population, elevation, temperature_min, temperature_max, "
        "temperature_avg, precipitation_total FROM city_summary ORDER BY city",
    ) == [
        ("Alpha", 2, 100_000, 50, 10.0, 20.0, 15.0, 2.0),
        ("Beta", 2, 200_000, 15, 15.0, 30.0, 22.5, 2.0),
    ]


def test_every_asset_reports_the_row_count_and_a_preview(materialize_weather: Materialize) -> None:
    result = materialize_weather()
    for asset in [
        "cities",
        "city_facts",
        "raw_weather",
        "daily_weather",
        "city_summary",
        "weather_dashboard",
    ]:
        metadata = metadata_of(result, asset)
        assert metadata["row_count"] == 2
        assert metadata["preview"].startswith("| ")


def test_city_summary_reports_the_chart_as_an_image(materialize_weather: Materialize) -> None:
    chart = metadata_of(materialize_weather(), "city_summary")["chart"]
    assert chart.startswith("![temperatures](data:image/png;base64,")


def test_dashboard_writes_the_html_report(
    materialize_weather: Materialize, dashboard_path: Path
) -> None:
    materialize_weather("2026-11-02", "2026-11-03")
    page = dashboard_path.read_text(encoding="utf-8")
    # The numbers of the city_summary table, and one chart for each of the two cities
    for text in ["Alpha", "Beta", "100,000", "200,000", "22.5"]:
        assert text in page
    assert page.count("data:image/png;base64,") == 2


def test_dashboard_reports_its_path_and_a_preview(
    materialize_weather: Materialize, dashboard_path: Path
) -> None:
    metadata = metadata_of(materialize_weather(), "weather_dashboard")
    assert metadata["path"] == str(dashboard_path)
    assert metadata["row_count"] == 2
    assert metadata["preview"].startswith("| city | country | population | elevation ")


def test_dashboard_is_replaced_when_the_assets_run_again(
    materialize_weather: Materialize, dashboard_path: Path
) -> None:
    materialize_weather("2026-11-02")
    first = dashboard_path.read_text(encoding="utf-8")
    materialize_weather("2026-11-02", "2026-11-04")
    assert dashboard_path.read_text(encoding="utf-8") != first


def freshness_policy(asset: dg.AssetsDefinition) -> dg.FreshnessPolicy | None:
    return asset.specs_by_key[asset.key].freshness_policy


def test_raw_weather_and_city_summary_must_be_fresh() -> None:
    """A missed daily run warns after a day and an hour, two missed runs fail."""
    expected = dg.FreshnessPolicy.time_window(
        fail_window=timedelta(hours=48), warn_window=timedelta(hours=25)
    )
    assert freshness_policy(raw_weather) == expected
    assert freshness_policy(city_summary) == expected


def test_the_other_assets_have_no_freshness_policy() -> None:
    assert freshness_policy(cities) is None


def test_assets_are_in_the_weather_group() -> None:
    assert cities.group_names_by_key[dg.AssetKey("cities")] == config.GROUP_NAME


def test_python_dash_m_prints_the_assets(capsys: pytest.CaptureFixture[str]) -> None:
    runpy.run_module("dagster_hello_world.defs.assets", run_name="__main__")
    lines = capsys.readouterr().out.splitlines()
    assert lines == [
        "cities depends on: nothing",
        "city_facts depends on: nothing",
        "raw_weather depends on: cities",
        "daily_weather depends on: cities, raw_weather",
        "city_summary depends on: city_facts, daily_weather",
        "weather_dashboard depends on: city_summary, daily_weather",
    ]


def test_importing_assets_does_not_warn_about_backfill_policy() -> None:
    """The warning filter must live in the package, so dagster dev and the workers stay quiet too."""
    result = subprocess.run(
        [
            sys.executable,
            "-W",
            "default",
            "-c",
            "from dagster_hello_world.defs.assets import raw_weather",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert "BetaWarning" not in result.stderr
    assert "backfill_policy" not in result.stderr


def test_raw_weather_and_daily_weather_report_the_days_and_the_cities(
    materialize_weather: Materialize,
) -> None:
    """Text for the first and last day, a number for the cities, so the UI can plot city_count."""
    result = materialize_weather("2026-11-02", "2026-11-04")
    for asset in ["raw_weather", "daily_weather"]:
        metadata = metadata_of(result, asset)
        assert metadata["first_day"] == "2026-11-02"
        assert metadata["last_day"] == "2026-11-04"
        assert metadata["city_count"] == 2


def test_raw_weather_reports_only_the_days_written_by_that_run(
    materialize_weather: Materialize,
) -> None:
    """A run for one day reports that day, even if the table already has other days."""
    materialize_weather("2026-11-02", "2026-11-04")
    metadata = metadata_of(materialize_weather("2026-11-06"), "raw_weather")
    assert metadata["first_day"] == "2026-11-06"
    assert metadata["last_day"] == "2026-11-06"
    assert metadata["city_count"] == 2


def test_daily_weather_reports_the_days_of_the_whole_table(
    materialize_weather: Materialize,
) -> None:
    """daily_weather is rebuilt in full every run, so the whole table is what the run wrote."""
    materialize_weather("2026-11-02", "2026-11-04")
    metadata = metadata_of(materialize_weather("2026-11-06"), "daily_weather")
    assert metadata["first_day"] == "2026-11-02"
    assert metadata["last_day"] == "2026-11-06"


def test_city_summary_reports_the_average_temperature_and_the_total_precipitation(
    materialize_weather: Materialize,
) -> None:
    """Floats, so the Dagster UI plots them across runs."""
    result = materialize_weather("2026-11-02", "2026-11-04")
    event = result.asset_materializations_for_node("city_summary")[0]
    metadata = metadata_of(result, "city_summary")
    # Alpha averages (20 + 10) / 2 = 15, Beta (30 + 15) / 2 = 22.5, so the mean is 18.75
    assert metadata["avg_temperature"] == 18.8
    # 2 cities * 3 days * 1.0 mm
    assert metadata["total_precipitation"] == 6.0
    assert isinstance(event.metadata["avg_temperature"], dg.FloatMetadataValue)
    assert isinstance(event.metadata["total_precipitation"], dg.FloatMetadataValue)
