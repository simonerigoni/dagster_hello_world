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

    def fetch_day(self, latitude: float, longitude: float, day: str) -> Weather:
        """Return the weather of one day, given as YYYY-MM-DD, at the given coordinates."""
        query = urlencode(
            {
                "latitude": latitude,
                "longitude": longitude,
                "start_date": day,
                "end_date": day,
                "daily": ",".join(config.DAILY_VARIABLES),
                "timezone": "UTC",
            }
        )
        with urllib.request.urlopen(f"{self.url}?{query}", timeout=30) as response:
            daily = json.load(response)["daily"]
        # One day was asked, so every variable has exactly one value
        return Weather(*(daily[variable][0] for variable in config.DAILY_VARIABLES))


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
    print(f"Groningen on {yesterday}: {open_meteo.fetch_day(53.22, 6.57, yesterday)}")
    sqlite = SQLiteResource(path=str(config.SQLITE_PATH))
    with sqlite.connect() as connection:
        rows = connection.execute(
            "SELECT city, population, elevation FROM city_facts ORDER BY city"
        ).fetchall()
    print(f"city_facts: {rows}")
