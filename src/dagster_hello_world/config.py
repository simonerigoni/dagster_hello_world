# Config
#
# python -m dagster_hello_world.config
"""The settings of the project. They are constants here, none of them is a secret, so no .env is needed.

The only setting that is read from the environment is the optional ALERT_WEBHOOK_URL, which can
contain a secret token and therefore comes from the shell environment.
"""

import os
from pathlib import Path

PROJECT_NAME = "dagster_hello_world"

# Paths. The package lives in src/dagster_hello_world, the repository root is two levels up.
ROOT = Path(__file__).resolve().parents[2]
DATA_FOLDER = ROOT / "data"
CITIES_CSV = DATA_FOLDER / "cities.csv"
IMAGES = ROOT / "images"
ASSET_GRAPH_PNG = IMAGES / "asset-graph.png"

# DuckDB file. Created on the first run and ignored by Git.
DUCKDB_PATH = ROOT / "temp" / "dagster_hello_world.duckdb"
# Committed source file with city population and elevation. Tests can point it elsewhere.
SQLITE_PATH = DATA_FOLDER / "city_facts.sqlite"
# The static HTML report written by the weather_dashboard asset. Ignored by Git.
DASHBOARD_PATH = ROOT / "output" / "weather_dashboard.html"
# The historical weather (archive) API serves every day from 1940 to yesterday. The forecast API
# (https://api.open-meteo.com/v1/forecast) only serves about the last three months, so it could
# not backfill older days, and using one API for every day keeps the values of a day the same.
OPEN_METEO_URL = "https://archive-api.open-meteo.com/v1/archive"
# Optional. When set, failed runs are also POSTed to this URL. It may contain a secret token.
ALERT_WEBHOOK_URL = os.getenv("ALERT_WEBHOOK_URL", "")

# The daily values asked to Open-Meteo. The order is the one of the Weather named tuple.
DAILY_VARIABLES = ["temperature_2m_max", "temperature_2m_min", "precipitation_sum"]
# The first day of the daily partitions, so a backfill covers about a month of weather.
FIRST_PARTITION_DATE = "2026-11-01"
GROUP_NAME = "weather"
# Declarative automation downloads the day before every day at 07:00 UTC.
DAILY_CRON = "0 7 * * *"

if __name__ == "__main__":
    print(f"{PROJECT_NAME = }")
    print(f"{ROOT = }")
    print(f"{DATA_FOLDER = }")
    print(f"{CITIES_CSV = }")
    print(f"{IMAGES = }")
    print(f"{ASSET_GRAPH_PNG = }")
    print(f"{DUCKDB_PATH = }")
    print(f"{SQLITE_PATH = }")
    print(f"{DASHBOARD_PATH = }")
    print(f"{OPEN_METEO_URL = }")
    # Never print the URL itself: webhook URLs usually contain a secret token
    print(f"ALERT_WEBHOOK_URL is set = {bool(ALERT_WEBHOOK_URL)}")
    print(f"{DAILY_VARIABLES = }")
    print(f"{FIRST_PARTITION_DATE = }")
    print(f"{GROUP_NAME = }")
    print(f"{DAILY_CRON = }")
