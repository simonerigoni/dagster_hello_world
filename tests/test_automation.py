"""Tests of the job, the automation, the sensors and the definitions that wire everything."""

import os
import runpy
import tomllib
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import pytest

from dagster_hello_world import config
from dagster_hello_world.definitions import defs as load_definitions
from dagster_hello_world.defs.automation import cities_csv_sensor
from dagster_hello_world.defs.resources import DuckDBResource, OpenMeteoResource, SQLiteResource
from tests.conftest import FakeOpenMeteo

Materialize = Callable[..., dg.ExecuteInProcessResult]

# The definitions that `dg dev` loads
defs = load_definitions()


def test_definitions_are_loadable() -> None:
    """Same check as `dg check defs`."""
    dg.Definitions.validate_loadable(defs)


def test_definitions_are_loaded_from_the_defs_folder() -> None:
    """Every module of src/dagster_hello_world/defs is found by load_from_defs_folder, so a new
    asset only needs a new function there, nothing to add to a list."""
    asset_graph = defs.resolve_asset_graph()
    assert {key.to_user_string() for key in asset_graph.get_all_asset_keys()} == {
        "cities",
        "city_facts",
        "raw_weather",
        "daily_weather",
        "city_summary",
        "weather_dashboard",
    }
    assert {key.name for key in asset_graph.asset_check_keys} == {
        "no_null_temperatures",
        "every_city_present",
        "every_city_has_facts",
    }
    assert [job.name for job in defs.jobs or []] == ["weather_job"]
    assert {sensor.name for sensor in defs.sensors or []} >= {
        "cities_csv_sensor",
        "run_failure_alert",
    }


def test_pyproject_points_dg_to_the_package() -> None:
    """`dg dev`, `dg check defs` and `dg list defs` find the project through [tool.dg]."""
    pyproject = tomllib.loads((config.ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["tool"]["dg"]["directory_type"] == "project"
    assert pyproject["tool"]["dg"]["project"]["root_module"] == "dagster_hello_world"
    assert "dagster" not in pyproject["tool"]


def test_resources_use_the_config() -> None:
    resources = defs.resources or {}
    database = resources["database"]
    assert isinstance(database, DuckDBResource)
    assert database.path == str(config.DUCKDB_PATH)
    sqlite = resources["sqlite"]
    assert isinstance(sqlite, SQLiteResource)
    assert sqlite.path == str(config.SQLITE_PATH)
    open_meteo = resources["open_meteo"]
    assert isinstance(open_meteo, OpenMeteoResource)
    assert open_meteo.url == config.OPEN_METEO_URL


def test_job_runs_the_assets_and_the_checks(
    database: DuckDBResource, cities_csv: Path, sqlite: SQLiteResource, dashboard_path: Path
) -> None:
    # The same definitions as the real ones, but with the fake API and the test SQLite file
    fake_defs = dg.Definitions(
        assets=defs.assets,
        asset_checks=defs.asset_checks,
        jobs=defs.jobs,
        resources={"database": database, "sqlite": sqlite, "open_meteo": FakeOpenMeteo()},
    )
    result = fake_defs.resolve_job_def("weather_job").execute_in_process(partition_key="2026-11-02")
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
    assert len(result.get_asset_check_evaluations()) == 3


def test_weather_job_runs_steps_in_one_process() -> None:
    """DuckDB allows one writer, so the steps of a run must not start in parallel."""
    job = defs.resolve_job_def("weather_job")
    assert job.executor_def is dg.in_process_executor


def test_definitions_use_the_in_process_executor() -> None:
    """cities and city_facts both write to DuckDB and can start together, including from
    `dagster asset materialize` and from Materialize in the UI, which use the implicit job."""
    assert defs.executor is dg.in_process_executor
    implicit_job = defs.resolve_implicit_global_asset_job_def()
    assert implicit_job.executor_def is dg.in_process_executor


def test_only_one_weather_job_run_can_use_the_database_at_a_time() -> None:
    """A backfill and the sensor must not open the DuckDB file together."""
    import yaml

    job = defs.resolve_job_def("weather_job")
    assert job.tags.get("database") == "duckdb"
    instance = yaml.safe_load((config.ROOT / "dagster.yaml").read_text(encoding="utf-8"))
    assert {
        "key": "database",
        "value": "duckdb",
        "limit": 1,
    } in instance["concurrency"]["runs"]["tag_concurrency_limits"]


def test_there_is_no_schedule_any_more() -> None:
    """Declarative automation replaces the daily schedule."""
    assert not defs.schedules


def test_automation_sensor_starts_stopped_and_tags_its_runs() -> None:
    """It starts stopped, so opening the UI never calls the API by itself. Its runs carry the
    database tag, so dagster.yaml lets only one of them use the DuckDB file at a time."""
    sensor = defs.resolve_sensor_def("default_automation_condition_sensor")
    assert isinstance(sensor, dg.AutomationConditionSensorDefinition)
    assert sensor.default_status == dg.DefaultSensorStatus.STOPPED
    assert sensor.run_tags == {"database": "duckdb"}


def evaluate(
    instance: dg.DagsterInstance, when: datetime, cursor: object = None
) -> dg.EvaluateAutomationConditionsResult:
    return dg.evaluate_automation_conditions(
        defs=defs,
        instance=instance,
        evaluation_time=when,
        cursor=cursor,  # pyright: ignore[reportArgumentType]
    )


def report(instance: dg.DagsterInstance, asset: str, partition: str | None = None) -> None:
    """Pretend that the asset was materialized, without running it."""
    instance.report_runless_asset_event(
        dg.AssetMaterialization(asset_key=asset, partition=partition)
    )


ASSET_NAMES = [
    "cities",
    "city_facts",
    "raw_weather",
    "daily_weather",
    "city_summary",
    "weather_dashboard",
]


def requested_keys(result: dg.EvaluateAutomationConditionsResult) -> set[str]:
    """The assets that an evaluation asks to materialize, with the partition when there is one."""
    return {
        f"{name}[{partition}]" if partition else name
        for name in ASSET_NAMES
        for partition in result.get_requested_partitions(dg.AssetKey(name))
    }


def test_at_7_utc_cities_and_then_yesterday_of_raw_weather_are_requested() -> None:
    instance = dg.DagsterInstance.ephemeral()
    before = evaluate(instance, datetime(2026, 12, 3, 6, 0, tzinfo=UTC))
    tick = evaluate(instance, datetime(2026, 12, 3, 7, 1, tzinfo=UTC), before.cursor)
    # cities has no parents, so it runs at the tick. raw_weather waits for it
    assert requested_keys(tick) == {"cities"}
    report(instance, "cities")
    after = evaluate(instance, datetime(2026, 12, 3, 7, 2, tzinfo=UTC), tick.cursor)
    assert requested_keys(after) == {"raw_weather[2026-12-02]"}


def test_downstream_assets_follow_when_raw_weather_changes() -> None:
    """daily_weather runs after a new day of raw_weather, then city_summary, then the dashboard,
    even when older days of raw_weather were never downloaded."""
    instance = dg.DagsterInstance.ephemeral()
    when = datetime(2026, 12, 3, 8, 0, tzinfo=UTC)
    for asset in ["cities", "city_facts"]:
        report(instance, asset)
    first = evaluate(instance, when)
    report(instance, "raw_weather", "2026-12-02")
    second = evaluate(instance, when, first.cursor)
    assert "daily_weather" in requested_keys(second)
    report(instance, "daily_weather")
    third = evaluate(instance, when, second.cursor)
    assert "city_summary" in requested_keys(third)
    report(instance, "city_summary")
    fourth = evaluate(instance, when, third.cursor)
    assert "weather_dashboard" in requested_keys(fourth)


def test_failure_alert_is_one_of_the_sensors() -> None:
    assert defs.resolve_sensor_def("run_failure_alert") is not None


def test_sensor_starts_stopped() -> None:
    assert defs.resolve_sensor_def("cities_csv_sensor").default_status == (
        dg.DefaultSensorStatus.STOPPED
    )


def run_sensor(cursor: str | None) -> tuple[object, str | None]:
    """Run the sensor once and return what it answered and the cursor it stored."""
    context = dg.build_sensor_context(cursor=cursor)
    return cities_csv_sensor(context), context.cursor


def test_sensor_starts_a_run_for_the_latest_day_when_the_file_is_new(cities_csv: Path) -> None:
    request, cursor = run_sensor(cursor=None)
    assert cursor == str(cities_csv.stat().st_mtime_ns)
    assert isinstance(request, dg.RunRequest)
    assert request.run_key == cursor
    assert request.partition_key is not None


def test_sensor_skips_when_the_file_did_not_change(cities_csv: Path) -> None:
    _, cursor = run_sensor(cursor=None)
    answer, _ = run_sensor(cursor=cursor)
    assert isinstance(answer, dg.SkipReason)
    assert answer.skip_message == "cities.csv did not change"


def test_sensor_starts_a_new_run_when_the_file_changes(cities_csv: Path) -> None:
    _, cursor = run_sensor(cursor=None)
    later = cities_csv.stat().st_mtime + 10
    os.utime(cities_csv, (later, later))
    answer, new_cursor = run_sensor(cursor=cursor)
    assert new_cursor != cursor
    assert isinstance(answer, dg.RunRequest)


def test_python_dash_m_prints_the_definitions(capsys: pytest.CaptureFixture[str]) -> None:
    runpy.run_module("dagster_hello_world.definitions", run_name="__main__")
    assert capsys.readouterr().out.splitlines() == [
        "assets = ['cities', 'city_facts', 'city_summary', 'daily_weather', 'raw_weather', "
        "'weather_dashboard']",
        "checks = ['every_city_has_facts', 'every_city_present', 'no_null_temperatures']",
        "jobs = ['weather_job']",
        "sensors = ['cities_csv_sensor', 'default_automation_condition_sensor', "
        "'run_failure_alert']",
    ]


def test_python_dash_m_prints_the_automation(capsys: pytest.CaptureFixture[str]) -> None:
    runpy.run_module("dagster_hello_world.defs.automation", run_name="__main__")
    assert capsys.readouterr().out.splitlines() == [
        "weather_job.name = 'weather_job'",
        "automation_sensor.name = 'default_automation_condition_sensor'",
        "cities_csv_sensor.name = 'cities_csv_sensor'",
    ]
