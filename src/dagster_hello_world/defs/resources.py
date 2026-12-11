# Resources
#
# python -m dagster_hello_world.defs.resources

import json
import sqlite3
import urllib.request
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date, timedelta
from pathlib import Path
from typing import NamedTuple
from urllib.parse import urlencode

import dagster as dg
import duckdb

from dagster_hello_world import config


class Weather(NamedTuple):
    """The weather of one city on one day. A value is None when the API has no data for it."""

    temperature_max: float | None
    temperature_min: float | None
    precipitation: float | None


class DuckDBResource(dg.ConfigurableResource):
    """The local DuckDB file. The assets open it one at a time, because DuckDB has one writer."""

    path: str

    @contextmanager
    def connect(self) -> Iterator[duckdb.DuckDBPyConnection]:
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        connection = duckdb.connect(self.path)
        try:
            yield connection
        finally:
            # Always close it, otherwise the file stays locked for the next asset
            connection.close()


class SQLiteResource(dg.ConfigurableResource):
    """The local SQLite file. It is a source, so the assets only read it."""

    path: str

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        connection = sqlite3.connect(self.path)
        try:
            yield connection
        finally:
            connection.close()


class OpenMeteoResource(dg.ConfigurableResource):
    """The Open-Meteo API. It is the only code that uses the internet, so the tests replace it."""

    url: str

    def fetch_days(
        self, latitude: float, longitude: float, first_day: str, last_day: str
    ) -> dict[str, Weather]:
        """Return the weather of every day from first_day to last_day (YYYY-MM-DD), by day.

        One call for the whole range, so a backfill of a month is one call per city.
        """
        query = urlencode(
            {
                "latitude": latitude,
                "longitude": longitude,
                "start_date": first_day,
                "end_date": last_day,
                "daily": ",".join(config.DAILY_VARIABLES),
                "timezone": "UTC",
            }
        )
        with urllib.request.urlopen(f"{self.url}?{query}", timeout=30) as response:
            daily = json.load(response)["daily"]
        # Every variable is a list with one value per day, in the order of "time"
        return {
            day: Weather(*(daily[variable][index] for variable in config.DAILY_VARIABLES))
            for index, day in enumerate(daily["time"])
        }


@dg.definitions
def resources() -> dg.Definitions:
    """The resources of the assets, and the executor, both chosen for the one DuckDB file."""
    return dg.Definitions(
        resources={
            "database": DuckDBResource(path=str(config.DUCKDB_PATH)),
            "sqlite": SQLiteResource(path=str(config.SQLITE_PATH)),
            "open_meteo": OpenMeteoResource(url=config.OPEN_METEO_URL),
        },
        # cities and city_facts both write to DuckDB and can start together.
        # The implicit job (Materialize in the UI, and `dg launch --assets`)
        # must not open the file in two processes.
        executor=dg.in_process_executor,
    )


if __name__ == "__main__":
    # Needs the internet: the weather of Groningen yesterday
    yesterday = (date.today() - timedelta(days=1)).isoformat()
    open_meteo = OpenMeteoResource(url=config.OPEN_METEO_URL)
    for day, weather in open_meteo.fetch_days(53.22, 6.57, yesterday, yesterday).items():
        print(f"Groningen on {day}: {weather}")
    sqlite = SQLiteResource(path=str(config.SQLITE_PATH))
    with sqlite.connect() as connection:
        rows = connection.execute(
            "SELECT city, population, elevation FROM city_facts ORDER BY city"
        ).fetchall()
    print(f"city_facts: {rows}")
