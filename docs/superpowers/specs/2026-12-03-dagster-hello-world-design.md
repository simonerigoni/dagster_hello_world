# Dagster Hello World design

Date: 2026-12-03. Status: approved by Simone.

## Goal

A simple Dagster project, similar to [dbt_hello_world](https://github.com/simonerigoni/dbt_hello_world), that is small to read but shows the cool parts of Dagster. It uses real data: a CSV file, a free API and a local DuckDB database.

## What it does

It reads a few cities from `data/cities.csv` (`name`, `country`, `latitude`, `longitude`) and downloads the daily weather of each city from [Open-Meteo](https://open-meteo.com/) (free, no API key): `temperature_2m_max`, `temperature_2m_min` and `precipitation_sum`. Everything is stored in a local DuckDB file, and it ends in a summary per city with a chart.

## Assets

Each asset is one short function. They all live in the `weather` group.

| Asset | Partitions | What it does |
| --- | --- | --- |
| `cities` | none | Loads `data/cities.csv` into the DuckDB table `cities` |
| `raw_weather` | daily | Calls the API for every city and writes the days of the partition to the table `raw_weather`, unchanged. Running a day again replaces that day |
| `daily_weather` | none | SQL: joins `raw_weather` with `cities` and adds the average temperature, and rebuilds the table `daily_weather` from all the days |
| `city_summary` | none | SQL: minimum, maximum and average temperature and the total rain per city, plus a bar chart shown in the Dagster UI |

Every asset reports metadata: the number of rows and a markdown preview of the table. `city_summary` also reports the chart as an image.

`raw_weather` and `daily_weather` keep nulls as the API returns them, so the asset checks have something real to catch.

## What it shows

One small piece for each feature.

- **Asset graph** in the UI, with metadata on every asset. The README has a picture of it, drawn with matplotlib by `python -m dagster_hello_world.graph`.
- **Asset checks** on `daily_weather`: `no_null_temperatures` and `every_city_present`. They play the role of the dbt tests.
- **Daily partitions and backfills** on `raw_weather`, starting on 2026-11-01. The partitioned asset uses a single-run backfill policy: DuckDB allows one writer at a time, so a backfill is one run that loops over the days instead of many runs fighting for the file lock.
- **Resources**: `DuckDBResource` (a tiny `ConfigurableResource`, no extra dependency) and `OpenMeteoResource`. The second one is the only place that talks to the internet, so the tests replace it with a fake.
- **Job and schedule**: `weather_job` runs all the assets, `weather_schedule` runs it every day at 07:00 UTC for the latest complete day.
- **Sensor**: `cities_csv_sensor` starts the job for the latest day when `data/cities.csv` changes (it remembers the file modification time as cursor), so a new city appears without a manual run.

The schedule and the sensor are stopped by default, so opening the UI never calls the internet by itself. Turn them on in the UI.

## Configuration

`src/dagster_hello_world/config.py` follows the pattern of `data_dashboard_project` and `my_life_calendar`:

- `.env` in the project folder is mandatory unless `ENV` is already set in the process environment. If it is missing, it raises `Exception("Error: .env was not found in the project folder")`. CI sets `ENV=github`.
- `load_dotenv(path, override=False)`: the process environment wins over the file.
- `.env` is ignored by Git, `.env.example` is versioned with the same header comments as the other repos.
- Settings: `ENV`, `DUCKDB_PATH` (default `temp/dagster_hello_world.duckdb`, relative to the project folder) and `OPEN_METEO_URL` (default: the Open-Meteo archive endpoint).
- No secrets exist in this project. If one is ever added, only `X is set = True` is printed.

## Repository setup

- Python 3.15, like the other repos. Dagster 1.13 supports it, so there is no deviation.
- uv project with the `src/dagster_hello_world` layout and `uv_build`.
- Runtime dependencies: `dagster`, `dagster-webserver`, `duckdb`, `python-dotenv`, `matplotlib`. The API client uses `urllib` from the standard library.
- Dev dependencies: `pre-commit`, `pyright`, `pytest-cov`, `ruff`.
- ruff, pyright and pytest with the same settings as dbt_hello_world. The pre-commit hook regenerates the tracked `COVERAGE.md`.
- `renovate.json`, `.github/FUNDING.yml` and `.github/workflows/ci.yml` that calls the shared `python-uv-ci.yml` v1.4.
- Dagster finds the definitions through `[tool.dagster]` in `pyproject.toml`.
- Every Python module has an `if __name__ == "__main__":` block that runs what the module can run, or prints its constants.

## Tests

No network and no `.env` needed (CI sets `ENV=github`).

- Assets are materialized with `dagster.materialize` against a temporary DuckDB file and a fake `OpenMeteoResource`.
- The asset checks are run for passing and failing data.
- The sensor, the schedule and the job are tested through their definitions.
- The API client is tested with `urllib.request.urlopen` replaced by canned JSON.
- The config tests cover the mandatory `.env`, the defaults and the printed constants.

## Not included (on purpose)

No IO manager (the assets write to DuckDB directly), no dagster-duckdb, no pandas, no GitHub Pages and no CLI. They would be more code for less to read.
