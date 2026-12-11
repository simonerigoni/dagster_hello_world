# Definitions
#
# python -m dagster_hello_world.definitions
#
# `dagster dev` and `dagster definitions validate` load `defs` from this module,
# see [tool.dagster] in pyproject.toml.

import dagster as dg

from dagster_hello_world import config
from dagster_hello_world.alerts import run_failure_alert
from dagster_hello_world.assets import (
    cities,
    city_facts,
    city_summary,
    daily_weather,
    raw_weather,
    weather_dashboard,
)
from dagster_hello_world.automation import cities_csv_sensor, weather_job, weather_schedule
from dagster_hello_world.checks import all_checks
from dagster_hello_world.resources import DuckDBResource, OpenMeteoResource, SQLiteResource

defs = dg.Definitions(
    assets=[cities, city_facts, raw_weather, daily_weather, city_summary, weather_dashboard],
    asset_checks=all_checks,
    jobs=[weather_job],
    schedules=[weather_schedule],
    sensors=[cities_csv_sensor, run_failure_alert],
    resources={
        "database": DuckDBResource(path=str(config.DUCKDB_PATH)),
        "sqlite": SQLiteResource(path=str(config.SQLITE_PATH)),
        "open_meteo": OpenMeteoResource(url=config.OPEN_METEO_URL),
    },
    # cities and city_facts both write to DuckDB and can start together.
    # The implicit job (Materialize in the UI, and `dagster asset materialize`)
    # must not open the file in two processes.
    executor=dg.in_process_executor,
)

if __name__ == "__main__":
    asset_graph = defs.resolve_asset_graph()
    print(f"assets = {sorted(key.to_user_string() for key in asset_graph.get_all_asset_keys())}")
    print(f"checks = {sorted(key.name for key in asset_graph.asset_check_keys)}")
    print(f"jobs = {[weather_job.name]}")
    print(f"schedules = {[weather_schedule.name]}")
    print(f"sensors = {[cities_csv_sensor.name, run_failure_alert.name]}")
