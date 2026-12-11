# Assets
#
# python -m dagster_hello_world.defs.assets

import warnings
from datetime import UTC, datetime, timedelta

import dagster as dg
import duckdb
from matplotlib.figure import Figure

from dagster_hello_world import config
from dagster_hello_world.dashboard import png_data_uri, render_dashboard
from dagster_hello_world.defs.resources import DuckDBResource, OpenMeteoResource, SQLiteResource

# The single-run backfill policy of raw_weather is still marked as beta.
# Filter it here, so dagster dev and the worker processes stay quiet too.
warnings.filterwarnings("ignore", category=dg.BetaWarning, message=".*backfill_policy.*")

# One partition per day, from the first day to yesterday
daily_partitions = dg.DailyPartitionsDefinition(start_date=config.FIRST_PARTITION_DATE)


# The automation runs every 24 hours, so a normal run never warns. One missed day warns (25 hours,
# a day plus an hour for a late run) and two missed days fail. Dagster evaluates it by itself in
# its daemon, which `dagster dev` starts, so no check or sensor is needed.
# raw_weather counts any partition, so a backfill of old days also makes it fresh.
daily_freshness = dg.FreshnessPolicy.time_window(
    fail_window=timedelta(hours=48), warn_window=timedelta(hours=25)
)

# Declarative automation, evaluated by the default_automation_condition_sensor.
# cities has no parents, so on_cron requests it at every tick. raw_weather waits until cities
# has run since the tick, then on_cron requests its latest partition: the day before.
every_day = dg.AutomationCondition.on_cron(config.DAILY_CRON)
# The other assets run as soon as one of their parents changes, like eager(). But eager() waits
# while any day of raw_weather is missing, and daily_weather reads all the days, so days that
# were never downloaded would block it forever. So only the latest day of raw_weather (and the
# other parents, which have no partitions) must be there; older days are backfilled by hand.
latest_parent_missing = dg.AutomationCondition.any_deps_match(
    dg.AutomationCondition.missing() & dg.AutomationCondition.in_latest_time_window()
)
when_parents_change = (
    dg.AutomationCondition.eager().without(~dg.AutomationCondition.any_deps_missing())
    & ~latest_parent_missing
)


def _table_metadata(connection: duckdb.DuckDBPyConnection, table: str) -> dict:
    """The metadata shown in the Dagster UI for a table: the row count and the first rows."""
    row_count = connection.execute(f"SELECT count(*) FROM {table}").fetchone()
    preview = connection.execute(f"SELECT * FROM {table} LIMIT 5")
    header = [column[0] for column in preview.description]
    lines = [
        "| " + " | ".join(header) + " |",
        "| " + " | ".join("---" for _ in header) + " |",
        *("| " + " | ".join(str(value) for value in row) + " |" for row in preview.fetchall()),
    ]
    return {
        "row_count": row_count[0] if row_count else 0,
        "preview": dg.MetadataValue.md("\n".join(lines)),
    }


def _weather_metadata(
    connection: duckdb.DuckDBPyConnection, table: str, first_day: str, last_day: str
) -> dict:
    """The table metadata, plus the days written by this run and the cities written in them.

    The numbers are stored as numbers, so the Dagster UI can plot them across runs.
    """
    row = connection.execute(
        f"SELECT count(DISTINCT city) FROM {table} WHERE day BETWEEN ? AND ?", [first_day, last_day]
    ).fetchone()
    city_count = row[0] if row else 0
    return {
        **_table_metadata(connection, table),
        "first_day": str(first_day),
        "last_day": str(last_day),
        "city_count": city_count,
    }


@dg.asset(group_name=config.GROUP_NAME, kinds={"csv", "duckdb"}, automation_condition=every_day)
def cities(database: DuckDBResource) -> dg.MaterializeResult:
    """The cities of data/cities.csv."""
    with database.connect() as connection:
        connection.execute(
            "CREATE OR REPLACE TABLE cities AS SELECT * FROM read_csv(?)", [str(config.CITIES_CSV)]
        )
        return dg.MaterializeResult(metadata=_table_metadata(connection, "cities"))


@dg.asset(group_name=config.GROUP_NAME, kinds={"sqlite", "duckdb"})
def city_facts(database: DuckDBResource, sqlite: SQLiteResource) -> dg.MaterializeResult:
    """The population and the elevation of every city, copied from data/city_facts.sqlite."""
    with sqlite.connect() as source:
        rows = source.execute(
            "SELECT city, country, population, elevation FROM city_facts ORDER BY city"
        ).fetchall()
    with database.connect() as connection:
        connection.execute(
            "CREATE OR REPLACE TABLE city_facts ("
            "city VARCHAR, country VARCHAR, population INTEGER, elevation INTEGER)"
        )
        connection.executemany("INSERT INTO city_facts VALUES (?, ?, ?, ?)", rows)
        return dg.MaterializeResult(metadata=_table_metadata(connection, "city_facts"))


@dg.asset(
    deps=[cities],
    partitions_def=daily_partitions,
    # DuckDB has one writer, so a backfill is one run that loops over the days
    backfill_policy=dg.BackfillPolicy.single_run(),
    group_name=config.GROUP_NAME,
    kinds={"api", "duckdb"},
    freshness_policy=daily_freshness,
    automation_condition=every_day,
)
def raw_weather(
    context: dg.AssetExecutionContext, database: DuckDBResource, open_meteo: OpenMeteoResource
) -> dg.MaterializeResult:
    """The daily weather of every city, as Open-Meteo returns it, one partition per day."""
    with database.connect() as connection:
        connection.execute(
            "CREATE TABLE IF NOT EXISTS raw_weather (city VARCHAR, day DATE, "
            "temperature_max DOUBLE, temperature_min DOUBLE, precipitation DOUBLE)"
        )
        city_rows = connection.execute(
            "SELECT name, latitude, longitude FROM cities ORDER BY name"
        ).fetchall()
        # One day, or the range of days of a backfill (a single run, see backfill_policy)
        first_day, last_day = context.partition_key_range.start, context.partition_key_range.end
        # Delete the days first, so running them again replaces them instead of duplicating them
        connection.execute(
            "DELETE FROM raw_weather WHERE day BETWEEN ? AND ?", [first_day, last_day]
        )
        for name, latitude, longitude in city_rows:
            # One call per city for all the days, so a backfill of a month takes seconds
            weather_by_day = open_meteo.fetch_days(latitude, longitude, first_day, last_day)
            connection.executemany(
                "INSERT INTO raw_weather VALUES (?, ?, ?, ?, ?)",
                [[name, day, *weather] for day, weather in weather_by_day.items()],
            )
        # Only the days of this run: its partition, or the range of a backfill
        return dg.MaterializeResult(
            metadata=_weather_metadata(connection, "raw_weather", first_day, last_day)
        )


@dg.asset(
    deps=[raw_weather, cities],
    group_name=config.GROUP_NAME,
    kinds={"duckdb", "sql"},
    automation_condition=when_parents_change,
)
def daily_weather(database: DuckDBResource) -> dg.MaterializeResult:
    """The weather with the country of the city and the average temperature of the day."""
    with database.connect() as connection:
        connection.execute("""
            CREATE OR REPLACE TABLE daily_weather AS
            SELECT
                cities.name AS city,
                cities.country,
                raw_weather.day,
                raw_weather.temperature_max,
                raw_weather.temperature_min,
                round((raw_weather.temperature_max + raw_weather.temperature_min) / 2, 1)
                    AS temperature_avg,
                raw_weather.precipitation
            FROM raw_weather
            INNER JOIN cities ON cities.name = raw_weather.city
            ORDER BY raw_weather.day, cities.name
        """)
        # daily_weather is not partitioned and is rebuilt in full every run, so the whole
        # table is what this run wrote
        first_day, last_day = connection.execute(
            "SELECT min(day), max(day) FROM daily_weather"
        ).fetchone() or (None, None)
        return dg.MaterializeResult(
            metadata=_weather_metadata(connection, "daily_weather", str(first_day), str(last_day))
        )


def _temperature_chart(rows: list[tuple]) -> str:
    """Draw the average temperature of each city with its minimum and maximum, as markdown."""
    names = [row[0] for row in rows]
    lowest = [row[1] for row in rows]
    highest = [row[2] for row in rows]
    average = [row[3] for row in rows]
    # Figure is used instead of pyplot, so no window or global state is involved
    figure = Figure(figsize=(7, 4))
    axes = figure.subplots()
    axes.bar(names, average, color="#4c78a8")
    axes.vlines(names, lowest, highest, color="black")
    axes.set_ylabel("Temperature (°C)")
    axes.set_title("Average, minimum and maximum temperature per city")
    figure.tight_layout()
    return f"![temperatures]({png_data_uri(figure)})"


@dg.asset(
    deps=[daily_weather, city_facts],
    group_name=config.GROUP_NAME,
    kinds={"duckdb", "sql"},
    freshness_policy=daily_freshness,
    automation_condition=when_parents_change,
)
def city_summary(database: DuckDBResource) -> dg.MaterializeResult:
    """The temperatures, the rain, the population and the elevation of every city, with a chart."""
    with database.connect() as connection:
        connection.execute("""
            CREATE OR REPLACE TABLE city_summary AS
            SELECT
                daily_weather.city,
                daily_weather.country,
                city_facts.population,
                city_facts.elevation,
                count(*) AS days,
                min(temperature_min) AS temperature_min,
                max(temperature_max) AS temperature_max,
                round(avg(temperature_avg), 1) AS temperature_avg,
                round(sum(precipitation), 1) AS precipitation_total
            FROM daily_weather
            LEFT JOIN city_facts ON city_facts.city = daily_weather.city
            GROUP BY daily_weather.city, daily_weather.country,
                     city_facts.population, city_facts.elevation
            ORDER BY daily_weather.city
        """)
        # A city without temperatures cannot be drawn. The no_null_temperatures check reports it
        chart_rows = connection.execute(
            "SELECT city, temperature_min, temperature_max, temperature_avg "
            "FROM city_summary WHERE temperature_avg IS NOT NULL ORDER BY city"
        ).fetchall()
        metadata = _table_metadata(connection, "city_summary")
        # The average of the city averages, and the rain of every city and day together.
        # Floats, so the Dagster UI plots them across runs. None when there is no weather yet.
        avg_temperature, total_precipitation = connection.execute(
            "SELECT round(avg(temperature_avg), 1), round(sum(precipitation_total), 1) "
            "FROM city_summary"
        ).fetchone() or (None, None)
    metadata["chart"] = dg.MetadataValue.md(_temperature_chart(chart_rows))
    metadata["avg_temperature"] = float(avg_temperature) if avg_temperature is not None else None
    metadata["total_precipitation"] = (
        float(total_precipitation) if total_precipitation is not None else None
    )
    return dg.MaterializeResult(metadata=metadata)


@dg.asset(
    deps=[city_summary, daily_weather],
    group_name=config.GROUP_NAME,
    kinds={"duckdb", "html"},
    automation_condition=when_parents_change,
)
def weather_dashboard(database: DuckDBResource) -> dg.MaterializeResult:
    """A static HTML report with the city table and a temperature chart per city."""
    with database.connect() as connection:
        summary = connection.execute(
            "SELECT city, country, population, elevation, days, temperature_min, "
            "temperature_max, temperature_avg, precipitation_total FROM city_summary ORDER BY city"
        ).fetchall()
        daily = connection.execute(
            "SELECT city, day, temperature_max, temperature_min, temperature_avg "
            "FROM daily_weather ORDER BY city, day"
        ).fetchall()
        metadata = _table_metadata(connection, "city_summary")
    generated_at = datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC")
    config.DASHBOARD_PATH.parent.mkdir(parents=True, exist_ok=True)
    config.DASHBOARD_PATH.write_text(render_dashboard(summary, daily, generated_at), "utf-8")
    # The row count and the preview are the ones of city_summary, which is what the page shows
    metadata["path"] = dg.MetadataValue.path(str(config.DASHBOARD_PATH))
    return dg.MaterializeResult(metadata=metadata)


if __name__ == "__main__":
    # Each asset with the assets it depends on
    for asset in [cities, city_facts, raw_weather, daily_weather, city_summary, weather_dashboard]:
        keys = sorted(key.to_user_string() for key in asset.asset_deps[asset.key])
        print(f"{asset.key.to_user_string()} depends on: {', '.join(keys) or 'nothing'}")
