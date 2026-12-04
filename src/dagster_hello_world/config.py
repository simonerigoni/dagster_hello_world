# Config
#
# python -m dagster_hello_world.config

import os
from pathlib import Path

PROJECT_NAME = "dagster_hello_world"

# Paths. The package lives in src/dagster_hello_world, the repository root is two levels up.
ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data"
CITIES_CSV = DATA / "cities.csv"
IMAGES = ROOT / "images"
ASSET_GRAPH_PNG = IMAGES / "asset-graph.png"


def _load_local_settings():
    """
    Load the local settings
    """
    from dotenv import load_dotenv

    env_path = ROOT / ".env"

    if env_path.is_file():
        # override=False: the process environment wins over .env.
        load_dotenv(env_path, override=False)
    else:
        raise Exception("Error: .env was not found in the project folder")


if not os.getenv("ENV"):
    _load_local_settings()

ENV = os.getenv("ENV", "local")
# Relative paths are relative to the project folder. Absolute paths are used as they are.
DUCKDB_PATH = ROOT / os.getenv("DUCKDB_PATH", "temp/dagster_hello_world.duckdb")
# Committed source file with city population and elevation. Tests can point it elsewhere.
SQLITE_PATH = ROOT / os.getenv("SQLITE_PATH", "data/city_facts.sqlite")
# The static HTML report written by the weather_dashboard asset. Ignored by Git.
DASHBOARD_PATH = ROOT / os.getenv("DASHBOARD_PATH", "output/weather_dashboard.html")
OPEN_METEO_URL = os.getenv("OPEN_METEO_URL", "https://archive-api.open-meteo.com/v1/archive")
# Optional. When set, failed runs are also POSTed to this URL. It may contain a secret token.
ALERT_WEBHOOK_URL = os.getenv("ALERT_WEBHOOK_URL", "")

# The daily values asked to Open-Meteo. The order is the one of the Weather named tuple.
DAILY_VARIABLES = ["temperature_2m_max", "temperature_2m_min", "precipitation_sum"]
# The first day of the daily partitions, so a backfill covers about a month of weather.
FIRST_PARTITION_DATE = "2026-11-01"
GROUP_NAME = "weather"
# The schedule runs every day at 07:00 UTC, for the day before.
SCHEDULE_HOUR_UTC = 7

if __name__ == "__main__":
    print(f"{PROJECT_NAME = }")
    print(f"{ROOT = }")
    print(f"{DATA = }")
    print(f"{CITIES_CSV = }")
    print(f"{IMAGES = }")
    print(f"{ASSET_GRAPH_PNG = }")
    print(f"{ENV = }")
    print(f"{DUCKDB_PATH = }")
    print(f"{SQLITE_PATH = }")
    print(f"{DASHBOARD_PATH = }")
    print(f"{OPEN_METEO_URL = }")
    # Never print the URL itself: webhook URLs usually contain a secret token
    print(f"ALERT_WEBHOOK_URL is set = {bool(ALERT_WEBHOOK_URL)}")
    print(f"{DAILY_VARIABLES = }")
    print(f"{FIRST_PARTITION_DATE = }")
    print(f"{GROUP_NAME = }")
    print(f"{SCHEDULE_HOUR_UTC = }")
