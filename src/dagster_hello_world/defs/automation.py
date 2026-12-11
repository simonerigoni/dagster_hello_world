# Job and sensors
#
# python -m dagster_hello_world.defs.automation

import dagster as dg

from dagster_hello_world import config
from dagster_hello_world.defs.assets import daily_partitions

# All the assets of the group and their checks, so one run of a day builds everything.
# DuckDB allows only one writer: the in-process executor runs the steps one after
# the other, and the database tag is limited to one run at a time (see dagster.yaml).
weather_job = dg.define_asset_job(
    "weather_job",
    selection=dg.AssetSelection.groups(config.GROUP_NAME),
    executor_def=dg.in_process_executor,
    tags={"database": "duckdb"},
)

# Evaluates the automation conditions of the assets (see assets.py) every 30 seconds and starts
# the runs. Dagster would create a sensor with this name by itself; it is written here to give
# its runs the database tag, so dagster.yaml lets only one run at a time use the DuckDB file,
# also next to a backfill or a run of cities_csv_sensor. It starts stopped, like Dagster's own,
# so opening the UI never calls the API by itself.
automation_sensor = dg.AutomationConditionSensorDefinition(
    "default_automation_condition_sensor",
    target=dg.AssetSelection.all(),
    run_tags={"database": "duckdb"},
    default_status=dg.DefaultSensorStatus.STOPPED,
)


@dg.sensor(job=weather_job, default_status=dg.DefaultSensorStatus.STOPPED)
def cities_csv_sensor(context: dg.SensorEvaluationContext) -> dg.RunRequest | dg.SkipReason:
    """Start the job for the latest day when data/cities.csv changes, for example a new city."""
    # The modification time is the cursor: the sensor remembers the last one it has seen
    modified = str(config.CITIES_CSV.stat().st_mtime_ns)
    if context.cursor == modified:
        return dg.SkipReason("cities.csv did not change")
    context.update_cursor(modified)
    # The run key makes Dagster ignore a second request for the same version of the file
    return dg.RunRequest(run_key=modified, partition_key=daily_partitions.get_last_partition_key())


if __name__ == "__main__":
    print(f"{weather_job.name = }")
    print(f"{automation_sensor.name = }")
    print(f"{cities_csv_sensor.name = }")
