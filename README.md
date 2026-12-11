# Dagster Hello World

[![CI](https://github.com/simonerigoni/dagster_hello_world/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/simonerigoni/dagster_hello_world/actions/workflows/ci.yml?query=branch%3Amain) [![License](https://img.shields.io/github/license/simonerigoni/dagster_hello_world)](LICENSE.md) [![Python](https://img.shields.io/badge/python-3.15-blue)](pyproject.toml) [![uv](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/uv/main/assets/badge/v0.json)](https://github.com/astral-sh/uv) [![pre-commit](https://img.shields.io/badge/pre--commit-enabled-brightgreen?logo=pre-commit)](https://github.com/pre-commit/pre-commit) [![Renovate](https://img.shields.io/badge/renovate-enabled-brightgreen?logo=renovatebot)](https://renovatebot.com)

## Introduction

A simple [Dagster](https://dagster.io/) Hello World with real data. It reads a few cities from a CSV file, their population and elevation from a SQLite file, downloads their daily weather from the free [Open-Meteo](https://open-meteo.com/) API and stores everything in a local [DuckDB](https://duckdb.org/) database, so no server and no API key are needed. It is the Dagster sibling of [dbt_hello_world](https://github.com/simonerigoni/dbt_hello_world): small enough to read in one sitting, but it shows the main features of Dagster. The assets are in the `weather` group:

- **cities**: loads `data/cities.csv` (`name`, `country`, `latitude` and `longitude`) into DuckDB.
- **city_facts**: copies `data/city_facts.sqlite` (`city`, `country`, `population` and `elevation`) into DuckDB. The SQLite file is committed, so this source needs no server.
- **raw_weather**: for every city and every day of a partition, it calls the API and saves the highest and lowest temperature and the rain of the day, unchanged. It has one daily partition per day, starting on 2026-11-01.
- **daily_weather**: a SQL asset that joins the weather with the cities and adds the average temperature of the day.
- **city_summary**: a SQL asset that joins the weather with the city facts, so it shows the minimum, maximum and average temperature, the total rain, the population and the elevation of every city, plus a bar chart that is shown in the Dagster UI.
- **weather_dashboard**: a static HTML report with the city table (population and elevation included) and a temperature chart for every city. It is one self-contained file, `output/weather_dashboard.html`: open it in a browser, it also works offline.

The project also shows:

- **Asset graph and metadata**: every asset reports its row count and a preview of its table, and `city_summary` also reports the chart as an image. `raw_weather` also reports `first_day`, `last_day` (text) and `city_count` of the days written by that run (its partition, or the range of a backfill), and `daily_weather`, which is rebuilt in full every run, reports the same three values for its whole table, and `city_summary` reports `avg_temperature` and `total_precipitation` as floats, so the Dagster UI can plot them across runs. All of it is visible on the asset in the UI.
- **Asset checks**: `no_null_temperatures` and `every_city_present` run on `daily_weather` after every run, like the data tests of dbt, and `every_city_has_facts` runs on `city_facts`. The API returns `null` for a day it has no data for, so the first one is a real check, not a decoration.
- **Partitions and backfills**: `raw_weather` has daily partitions. Select a range of days in the UI to backfill them. DuckDB allows only one writer at a time, so `raw_weather` uses a single-run backfill policy: a backfill is one run that loops over the days instead of many runs that fight for the database file. The definitions and the job use the in-process executor, so the assets and the checks of one run are not started in parallel (`cities` and `city_facts` can start together, and both write to the file). `dagster.yaml` limits `weather_job` to one run at a time, so a backfill and the `cities_csv_sensor` cannot open the file together.
- **Resources**: `DuckDBResource` opens the warehouse, `SQLiteResource` reads the city facts and `OpenMeteoResource` is the only code that talks to the internet. They are configured from `config.py`, and the tests replace the API with a fake.
- **Job and declarative automation**: `weather_job` builds all the assets in one run, for the `cities_csv_sensor` and by hand. Every day the assets update by themselves with [declarative automation](https://docs.dagster.io/guides/automate/declarative-automation): `cities` and `raw_weather` have `AutomationCondition.on_cron("0 7 * * *")`, so at 07:00 UTC `cities` runs, and as soon as it has run `raw_weather` downloads its latest partition, the day before. `daily_weather`, `city_summary` and `weather_dashboard` follow their parents with `AutomationCondition.eager()`: each one runs as soon as a parent has changed, also after a backfill or a run by hand. `eager()` normally waits while any partition of a parent is missing; here only the latest day of `raw_weather` has to be there, because older days that were never downloaded would otherwise block `daily_weather` forever.
- **Sensor**: `cities_csv_sensor` starts the job for the latest day when `data/cities.csv` changes, so a new city gets its weather without any manual run. It remembers the modification time of the file as its cursor.

- **Freshness**: `raw_weather` and `city_summary` have a freshness policy. They warn when they are older than 25 hours (a day plus an hour for a late run, so the daily automation never warns) and fail after 48 hours (two missed runs). Dagster evaluates the policies by itself in its daemon, which `dg dev` starts. The state shows in the UI next to the asset.
- **Failure alerts**: `run_failure_alert` is a run failure sensor. It logs the job, the run id and the error of every failed run and, when `ALERT_WEBHOOK_URL` is set, also POSTs them as JSON to that URL, for example a Slack incoming webhook. A broken webhook is logged and never breaks the sensor.

The automation conditions only describe when an asset should run. A sensor evaluates them and starts the runs: `default_automation_condition_sensor`, which `dg dev` runs in its daemon. Nothing updates by itself unless that sensor is running.

In Dagster 1.13, when assets have automation conditions, Dagster adds a sensor with this name by itself, and it starts stopped (its default status is `STOPPED`). This project defines it in `defs/automation.py` with the same name, only to give its runs the `database: duckdb` tag, so `dagster.yaml` lets only one run at a time use the DuckDB file, also next to a backfill or a run of `cities_csv_sensor`. It also starts stopped, so opening the UI never calls the API by itself. Turn it on once in **Automation**; with a `DAGSTER_HOME` (see below) Dagster remembers that it is on. It evaluates the conditions about every 30 seconds.

The `cities_csv_sensor` is stopped by default too. `run_failure_alert` starts on, because it only logs and, when you set a webhook, sends the alert.

## Software and libraries

This project uses Python 3.15, [uv](https://docs.astral.sh/uv/), `dagster`, `dagster-webserver`, `duckdb`, `matplotlib` for the charts. The API client only uses `urllib` from the standard library, and the SQLite source only uses `sqlite3`. It is a Python package with the `src` layout, built with `uv_build`, and it follows the Dagster project layout of the `dg` CLI (`dagster-dg-cli`, a development dependency): `[tool.dg]` in `pyproject.toml` points `dg` to the package, `src/dagster_hello_world/definitions.py` loads everything in `src/dagster_hello_world/defs/` with `load_from_defs_folder`, and the helpers that are not Dagster definitions (`config.py`, `dashboard.py`, `graph.py`, `seed_city_facts.py`) stay next to it.

```text
src/dagster_hello_world
├── config.py           # settings, as constants
├── definitions.py      # what dg loads: load_from_defs_folder(defs/)
├── dashboard.py        # the HTML report
├── graph.py            # draws images/asset-graph.png
├── seed_city_facts.py  # recreates data/city_facts.sqlite
└── defs
    ├── assets.py       # the six assets
    ├── checks.py       # the asset checks
    ├── automation.py   # the job and the cities.csv sensor
    ├── alerts.py       # the run failure sensor
    └── resources.py    # DuckDB, SQLite, Open-Meteo and the in-process executor
```

## Data

Have a look at the `data` folder and its [DATA.md](data/DATA.md) file.

## Configuration

To set up a local environment and install all dependencies, run `uv sync` from the project folder.

The settings are constants in `src/dagster_hello_world/config.py`. None of them is a secret, so the project needs no `.env` file. To change one, edit `config.py`.

| Constant | What it is | Value |
| --- | --- | --- |
| `DUCKDB_PATH` | DuckDB file, ignored by Git | `temp/dagster_hello_world.duckdb` |
| `SQLITE_PATH` | SQLite source with city population and elevation | `data/city_facts.sqlite` |
| `DASHBOARD_PATH` | HTML report of `weather_dashboard`, ignored by Git | `output/weather_dashboard.html` |
| `OPEN_METEO_URL` | Open-Meteo historical weather (archive) API, which serves every day from 1940 to yesterday | `https://archive-api.open-meteo.com/v1/archive` |

The only setting that is read from the environment is the optional `ALERT_WEBHOOK_URL`, because a webhook URL usually contains a secret token. Set it in the shell before starting Dagster, see [Failure alerts](#failure-alerts). To see the current settings, run `uv run python -m dagster_hello_world.config`, it only prints `ALERT_WEBHOOK_URL is set = True` or `False`.

## Code Quality

Code quality is maintained through automated checks and linting using pre-commit.

Pre-commit is a framework for managing and maintaining multi-language pre-commit hooks. A pre-commit hook is a script that runs before a commit operation in a version control system. This allows to shift left code quality checks and remediations. You can change the hooks by updating the file `.pre-commit-config.yaml`.

To trigger the pre-commit hooks without an actual commit you can run `uv run pre-commit run --all-files -v`.

It is also possible to run manually the individual tools:

- `uv run ruff check --fix`
- `uv run ruff format .`
- `uv run pyright .`

## Testing

Tests are implemented using `pytest` and coverage is tracked with `pytest-cov`. They need neither the internet nor any configuration file:

- `tests/test_resources.py`: the DuckDB file is created and closed, the SQLite file is read and closed, and the API client asks for a range of days in one request and reads every day, with `urlopen` replaced by a canned answer, so the tests never use the network
- `tests/test_smoke.py`: an end-to-end test. It loads the real definitions from the `defs/` folder and materializes every asset and check with `dg.materialize`, on a temporary DuckDB file, a temporary copy of the SQLite file and a temporary dashboard, with the Open-Meteo calls answered by a canned response. It checks that the run succeeds and that the three checks pass
- `tests/test_assets.py`: the six assets are materialized with Dagster's `materialize` on a temporary DuckDB file, a temporary SQLite file and a fake API. It checks the tables, the metadata and the chart, that running a day again replaces it, and that a range of days (a backfill) runs in one run with one API call per city, and the days, the city count, the average temperature and the total precipitation in the metadata
- `tests/test_checks.py`: the asset checks pass on good data and fail on missing temperatures, on a city without weather and on a city without a `city_facts` row
- `tests/test_automation.py`: the job, the in-process executor, the one-run-at-a-time database tag, the automation (with `evaluate_automation_conditions`: at 07:00 UTC `cities` and then the day before of `raw_weather` are requested, and the assets downstream follow, even when older days are missing), the automation sensor (stopped, tagged), the sensor (new file, same file and changed file) and the loading of the definitions from the `defs/` folder, like `dg check defs`
- `tests/test_dashboard.py`: the HTML report has the table and one chart per city, is self-contained, escapes the city names and copes with missing facts and temperatures
- `tests/test_alerts.py`: a failed run is always logged, posted to the webhook only when it is set, and a webhook that does not answer is logged without breaking the sensor and without leaking the URL. The HTTP call is replaced by a fake
- `tests/test_graph.py`: the columns of the asset graph and the picture
- `tests/test_config.py`: the fixed constants, that the configuration loads without a `.env` file, that the webhook URL comes from the shell environment, and the printed constants
- `tests/test_seed_city_facts.py`: the seed writes one row per city, replaces an existing file, and refuses a city with no sample values

Every module also has an `if __name__ == "__main__":` block, which is tested too.

The detailed coverage report is generated by the pre-commit hook and it is available in [COVERAGE.md](COVERAGE.md) file.

On GitHub, the CI runs these checks with the shared workflow, and a separate `dg check defs` job checks that Dagster can load the definitions.

It is also possible to run manually the individual tests:

- `uv run pytest`
- `uv run pytest tests/test_assets.py`

## Running the code

Start Dagster from the root of the repository:

```bash
uv run dg dev
```

`dg dev` starts the web server and the daemon, like the older `dagster dev`.

Open [http://localhost:3000](http://localhost:3000) and go to **Assets**:

1. Select all the assets and click **Materialize selected**, then choose the day to download. To get more days, backfill `raw_weather` (see [Backfilling past days](#backfilling-past-days)).
2. Click an asset to see its row count, the preview of its table and, for `city_summary`, the chart. The **Checks** tab of `daily_weather` shows the asset checks. `weather_dashboard` shows the path of its report.
3. Open **Automation** and turn on `default_automation_condition_sensor`, so the assets update every day by themselves, and `cities_csv_sensor`. The CSV sensor starts a run as soon as it is turned on, and again every time `data/cities.csv` changes.

By default Dagster keeps its runs in a temporary folder that is removed when it stops. The `dagster.yaml` file in the project folder is still used, so the one-run-at-a-time limit applies. To keep the history and the on/off state of the sensors, give it a folder and copy `dagster.yaml` there, otherwise the limit is not applied:

```bash
mkdir -p temp/dagster_home
cp dagster.yaml temp/dagster_home/
DAGSTER_HOME=$PWD/temp/dagster_home uv run dg dev
```

### Backfilling past days

`raw_weather` has one partition per day, from `FIRST_PARTITION_DATE` (2026-11-01, in `config.py`) to yesterday. The daily automation only downloads the latest day, so older days are filled with a backfill.

The data comes from the Open-Meteo [historical weather API](https://open-meteo.com/en/docs/historical-weather-api) (`https://archive-api.open-meteo.com/v1/archive`), which serves every day from 1940 to yesterday. The [forecast API](https://open-meteo.com/en/docs) only serves about the last three months (it answers `Parameter 'start_date' is out of allowed range` for older days), so the project uses the archive API for the daily run and for backfills, and the values of a day are the same whichever way it was downloaded. To backfill days before 2026-11-01, move `FIRST_PARTITION_DATE` back.

A backfill is a single run (the single-run backfill policy, because DuckDB has one writer), and `raw_weather` asks the API once per city for the whole range, so a month of the five cities takes a few seconds. After it, `daily_weather`, `city_summary` and `weather_dashboard` follow by themselves if `default_automation_condition_sensor` is on; otherwise materialize them by hand.

In the UI: open **Assets**, click `raw_weather`, then **Materialize**, select the range of days (for example 2026-11-01 to 2026-11-30, or **Missing** only) and click **Launch backfill**. Follow it under **Runs** › **Backfills**.

From the command line, in the shell, without the web server:

```bash
uv run dg launch --assets raw_weather --partition-range 2026-11-01...2026-11-30
```

The range only works for `raw_weather` on its own, because `dg launch` runs a range in one run only for assets with a single-run backfill policy. Then update the rest:

```bash
uv run dg launch --assets daily_weather,city_summary,weather_dashboard
```

Use the same `DAGSTER_HOME` as `dg dev` (see above) to see these runs in the UI.

### The dashboard

After `weather_dashboard` has run, open `output/weather_dashboard.html` in a browser, for example `xdg-open output/weather_dashboard.html` on Linux or `open output/weather_dashboard.html` on macOS. It is rebuilt every time the job runs, from the DuckDB tables.

### Failure alerts

To get failed runs in Slack, create an incoming webhook, export its URL in the shell and start `dg dev` from that same shell:

```bash
export ALERT_WEBHOOK_URL=https://hooks.slack.com/services/...
```

On Windows PowerShell:

```powershell
$env:ALERT_WEBHOOK_URL = "https://hooks.slack.com/services/..."
```

The project does not use a `.env` file. The `dg` and `dagster` commands, and also `dg dev` and the daemon, read a `.env` file in the project folder if there is one, and its values win over the shell. So if a stray `.env` from an older version of the project is still there, delete it, otherwise it can override the URL you exported.

The payload is `{"text": "...", "job_name": "...", "run_id": "...", "error": "..."}`. Without the setting the sensor only writes the failure to the log of the sensor. To try it, make a run fail, for example by moving `data/city_facts.sqlite` away, and launch `weather_job` from the UI (give it a partition): the sensor reacts within a minute. It only sees runs that Dagster launched (UI, sensors, `dagster job launch`), not the ones of `dagster asset materialize` or `dg launch`, which run in the shell. Put the file back with `git checkout data/city_facts.sqlite`.

Other useful commands:

| Command | What it does |
| --- | --- |
| `uv run dg check defs` | Loads the definitions and checks them |
| `uv run dg list defs` | Lists the assets, the checks, the jobs, the sensors and the resources |
| `uv run dg launch --assets cities,city_facts` | Materializes assets from the command line, in the shell, without the web server |
| `uv run python -m dagster_hello_world.definitions` | Prints the assets, the checks, the job and the sensors |
| `uv run python -m dagster_hello_world.graph` | Draws `images/asset-graph.png` |
| `uv run python -m dagster_hello_world.defs.resources` | Downloads yesterday's weather of Groningen, to try the API, and prints the city facts |
| `uv run python -m dagster_hello_world.defs.alerts` | Prints the sensor name and whether `ALERT_WEBHOOK_URL` is set |
| `uv run python -m dagster_hello_world.dashboard` | Renders a page with two invented cities, to try the layout |
| `uv run python -m dagster_hello_world.seed_city_facts` | Recreates `data/city_facts.sqlite` from `cities.csv` and the fixed sample values |

The DuckDB file is `temp/dagster_hello_world.duckdb`, you can open it with the [DuckDB CLI](https://duckdb.org/docs/stable/clients/cli/overview) or from Python, for example `duckdb temp/dagster_hello_world.duckdb "SELECT * FROM city_summary"`. Close it before running Dagster again, because DuckDB allows one writer.

## Results

This is the asset graph of the project. The `raw_weather` asset, in blue, has the daily partitions. It is generated by `uv run python -m dagster_hello_world.graph`, see `src/dagster_hello_world/graph.py`. After changing the assets, run it again and commit the new picture.

![Dagster asset graph](images/asset-graph.png)

This is the same lineage as the Dagster UI shows it. It is exported by hand: open the Global asset lineage page in `dg dev`, export it as SVG and save it as `images/Global_asset_lineage.svg`. Nothing regenerates it, so after changing the assets export it again and commit the new file.

![Dagster global asset lineage](images/Global_asset_lineage.svg)

This is the report of `weather_dashboard`, `output/weather_dashboard.html`, opened in a browser. Dagster rewrites the HTML every time `weather_dashboard` runs, by hand, with `weather_job` or with the daily automation (once `default_automation_condition_sensor` is on), so it always shows the latest run. The screenshot is taken by hand and nothing regenerates it, so after changing the dashboard take a new one and commit it as `images/weather-dashboard.png`:

![Weather dashboard](images/weather-dashboard.png)

This is `city_summary` after a backfill of all the days from 2026-11-01 to 2026-12-02 (32 days):

| City | Country | Population | Elevation (m) | Days | Min (°C) | Max (°C) | Average (°C) | Rain (mm) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Groningen | Netherlands | 238,000 | 7 | 32 | -3.8 | 13.0 | 4.5 | 55.3 |
| Lisbon | Portugal | 567,000 | 2 | 32 | 9.5 | 25.9 | 16.4 | 226.5 |
| Milan | Italy | 1,372,000 | 120 | 32 | -1.9 | 16.1 | 8.4 | 137.2 |
| Oslo | Norway | 709,000 | 23 | 32 | -9.9 | 9.0 | 0.9 | 28.0 |
| Zurich | Switzerland | 436,000 | 408 | 32 | -2.4 | 14.7 | 5.4 | 184.3 |

## List of activities

In the [TODO.md](TODO.md) file you can find the list of tasks and ongoing activities.

## Licensing and acknowledgements

Have a look at [LICENSE.md](LICENSE.md). The weather data comes from [Open-Meteo](https://open-meteo.com/), which is free for non-commercial use with attribution, see its [terms](https://open-meteo.com/en/terms).

## Outro

I hope this repository was interesting and thank you for taking the time to check it out. Let me know if you have any question and if you like the content that I create feel free to [buy me a coffee](https://www.buymeacoffee.com/simonerigoni).
