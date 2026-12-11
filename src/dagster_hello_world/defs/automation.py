# Job, schedule and sensor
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

# Runs the partition of the day before. It starts stopped, so opening the UI never calls the API
weather_schedule = dg.build_schedule_from_partitioned_job(
    weather_job,
    name="weather_schedule",
    hour_of_day=config.SCHEDULE_HOUR_UTC,
    default_status=dg.DefaultScheduleStatus.STOPPED,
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
    print(f"{weather_schedule.name = }")
    print(f"{cities_csv_sensor.name = }")
