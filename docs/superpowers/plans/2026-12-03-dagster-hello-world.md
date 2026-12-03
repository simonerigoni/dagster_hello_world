# Dagster Hello World Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the weather project described in `docs/superpowers/specs/2026-12-03-dagster-hello-world-design.md`.

**Architecture:** A small `src/dagster_hello_world` package. Four assets write to a local DuckDB file through two resources (`DuckDBResource`, `OpenMeteoResource`). Checks, a job, a schedule and a sensor sit on top. `definitions.py` wires everything for `dagster dev`.

**Tech Stack:** Python 3.15, Dagster 1.13, DuckDB, matplotlib (chart and graph picture), urllib (HTTP), python-dotenv, uv, ruff, pyright, pytest-cov, pre-commit.

## Global Constraints

- Simplicity first: clear names, small functions, comments that explain why, no extra dependencies.
- Every Python module has an `if __name__ == "__main__":` block.
- Never print secrets (print `X is set = {bool(X)}`).
- Tests use no network and no `.env` (CI sets `ENV=github`).
- `.env` is mandatory unless `ENV` is already set. `.env` is ignored, `.env.example` is versioned.
- CI calls `simonerigoni/github/.github/workflows/python-uv-ci.yml@47b0f4c8f10652b71690ef9c8d879ef2faee47b8 # v1.4`.
- Work test-first: write the test, watch it fail for the right reason, then write the minimal code.

---

## Task 1: Project setup and config

**Files:** `pyproject.toml`, `.python-version`, `.gitignore`, `.env.example`, `.pre-commit-config.yaml`, `renovate.json`, `.github/FUNDING.yml`, `.github/workflows/ci.yml`, `src/dagster_hello_world/__init__.py`, `src/dagster_hello_world/config.py`, `tests/test_config.py`

**Interfaces:**
- Produces: `config.ROOT`, `DATA`, `CITIES_CSV`, `IMAGES`, `ASSET_GRAPH_PNG`, `ENV`, `DUCKDB_PATH: Path`, `OPEN_METEO_URL`, `DAILY_VARIABLES`, `FIRST_PARTITION_DATE`, `GROUP_NAME`, `SCHEDULE_HOUR_UTC`, `_load_local_settings()`

- [ ] Write `tests/test_config.py`: `.env` missing raises `Exception("Error: .env was not found in the project folder")`; `.env` found is loaded with `override=False`; `DUCKDB_PATH` is absolute and under the project folder; `python -m dagster_hello_world.config` prints every constant.
- [ ] Run it, see it fail (module missing).
- [ ] Write `config.py` in the style of `data_dashboard_project/src/config.py`.
- [ ] Run it, see it pass. Commit with the tooling files.

## Task 2: Resources

**Files:** `src/dagster_hello_world/resources.py`, `tests/test_resources.py`

**Interfaces:**
- Produces: `DuckDBResource(path: str).connect()` (context manager yielding a DuckDB connection, creates the parent folder), `Weather(temperature_max, temperature_min, precipitation)` named tuple (floats or `None`), `OpenMeteoResource(url: str).fetch_day(latitude: float, longitude: float, day: str) -> Weather`

- [ ] Write tests: `connect` creates the folder and the file and closes the connection; `fetch_day` builds the right query string and parses the canned JSON (`urlopen` replaced); null values stay `None`; `python -m dagster_hello_world.resources` runs.
- [ ] See them fail, implement, see them pass, commit.

## Task 3: Assets

**Files:** `src/dagster_hello_world/assets.py`, `data/cities.csv`, `data/DATA.md`, `tests/conftest.py`, `tests/test_assets.py`

**Interfaces:**
- Consumes: both resources from Task 2, `config`
- Produces: assets `cities`, `raw_weather` (daily partitions, single-run backfill), `daily_weather` (unpartitioned, rebuilt from all the days), `city_summary`; `daily_partitions`

- [ ] `conftest.py`: fixtures for a temporary `DuckDBResource` and a `FakeOpenMeteo` that returns fixed values (and `None` for one city on request).
- [ ] Tests: materialize all four for one partition and check the tables and the metadata (`row_count`, `preview`, `chart`); running the same day twice does not duplicate rows; a range of days in one run (range tags) writes every day.
- [ ] See them fail, implement, see them pass, commit.

## Task 4: Asset checks

**Files:** `src/dagster_hello_world/checks.py`, `tests/test_checks.py`

- [ ] Tests: both checks pass on good data; `no_null_temperatures` fails when the fake returns nulls; `every_city_present` fails when a city is missing from `daily_weather`.
- [ ] See them fail, implement, see them pass, commit.

## Task 5: Job, schedule, sensor and definitions

**Files:** `src/dagster_hello_world/automation.py`, `src/dagster_hello_world/definitions.py`, `tests/test_automation.py`, `tests/test_definitions.py`, `pyproject.toml` (`[tool.dagster]`)

**Interfaces:**
- Produces: `weather_job`, `weather_schedule`, `cities_csv_sensor`, `defs`

- [ ] Tests: the job selects the four assets and runs with a partition key; the schedule is stopped by default, runs at `SCHEDULE_HOUR_UTC` (07:00) and returns the day before; the sensor skips when the file is unchanged and returns a `RunRequest` with the new mtime as cursor when it changes; `defs` is loadable (`Definitions.validate_loadable`).
- [ ] See them fail, implement, see them pass, commit.

## Task 6: Asset graph picture

**Files:** `src/dagster_hello_world/graph.py`, `tests/test_graph.py`, `images/asset-graph.png`

- [ ] Tests: columns follow the dependencies, the picture file is written and is a PNG.
- [ ] See them fail, implement, see them pass, generate `images/asset-graph.png`, commit.

## Task 7: Documentation and final checks

**Files:** `README.md`, `TODO.md`, `COVERAGE.md`

- [ ] Write the README in the style of dbt_hello_world, and `TODO.md`.
- [ ] Run `uv run pre-commit run --all-files`, `uv run dagster definitions validate`, and one real materialization of a single partition.
- [ ] Self-review the diff, then commit.
