# Dagster Hello World

[![CI](https://github.com/simonerigoni/dagster_hello_world/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/simonerigoni/dagster_hello_world/actions/workflows/ci.yml?query=branch%3Amain) [![License](https://img.shields.io/github/license/simonerigoni/dagster_hello_world)](LICENSE.md) [![Python](https://img.shields.io/badge/python-3.15-blue)](pyproject.toml) [![uv](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/uv/main/assets/badge/v0.json)](https://github.com/astral-sh/uv) [![pre-commit](https://img.shields.io/badge/pre--commit-enabled-brightgreen?logo=pre-commit)](https://github.com/pre-commit/pre-commit) [![Renovate](https://img.shields.io/badge/renovate-enabled-brightgreen?logo=renovatebot)](https://renovatebot.com)

## Introduction

A simple [Dagster](https://dagster.io/) Hello World with real data. It reads cities from a CSV file, their population and elevation from a SQLite file, downloads their daily weather from the free [Open-Meteo](https://open-meteo.com/) API and stores everything in a local [DuckDB](https://duckdb.org/) database. No server and no API key are needed. It is the Dagster sibling of [dbt_hello_world](https://github.com/simonerigoni/dbt_hello_world).

The assets are in the `weather` group:

- **cities**: loads `data/cities.csv` (`name`, `country`, `latitude`, `longitude`) into DuckDB.
- **city_facts**: copies `data/city_facts.sqlite` (`city`, `country`, `population`, `elevation`) into DuckDB.
- **raw_weather**: downloads the highest and lowest temperature and the rain of every city and day. It has one daily partition per day, starting on 2026-11-01.
- **daily_weather**: a SQL asset that joins the weather with the cities and adds the average temperature.
- **city_summary**: a SQL asset that joins the weather with the city facts (temperatures, rain, population, elevation) and adds a bar chart shown in the Dagster UI.
- **weather_dashboard**: a self-contained HTML report, `output/weather_dashboard.html`, with the city table and a temperature chart per city. It also works offline.

The project also shows:

- **Metadata and asset checks**: every asset reports its row count and a table preview, and `city_summary` its chart. `no_null_temperatures` and `every_city_present` check `daily_weather`, `every_city_has_facts` checks `city_facts`.
- **Partitions and backfills**: select a range of days of `raw_weather` in the UI to backfill them. DuckDB allows one writer at a time, so `raw_weather` uses a single-run backfill policy, the runs use the in-process executor, and `dagster.yaml` limits runs tagged `database: duckdb` to one at a time.
- **Resources**: `DuckDBResource`, `SQLiteResource` and `OpenMeteoResource` (the only code that calls the API), configured from `config.py`. The tests replace the API with a fake.
- **Job and declarative automation**: `weather_job` builds all the assets. With [declarative automation](https://docs.dagster.io/guides/automate/declarative-automation), `cities` and `raw_weather` run every day at 07:00 UTC (`on_cron("0 7 * * *")`), and `daily_weather`, `city_summary` and `weather_dashboard` follow with `eager()`. Only the latest day of `raw_weather` has to be there, so older days that were never downloaded do not block `daily_weather`.
- **Sensor**: `cities_csv_sensor` starts the job for the latest day when `data/cities.csv` changes.
- **Freshness**: `raw_weather` and `city_summary` warn when they are older than 25 hours and fail after 48 hours.
- **Failure alerts**: `run_failure_alert` logs every failed run and, when `ALERT_WEBHOOK_URL` is set, POSTs it as JSON to that URL, for example a Slack incoming webhook.

The automation conditions are evaluated by `default_automation_condition_sensor`. This project defines it in `defs/automation.py` only to give its runs the `database: duckdb` tag. It and `cities_csv_sensor` start stopped, so opening the UI never calls the API by itself; `run_failure_alert` starts on.

## Software and libraries

This project uses Python 3.15, [uv](https://docs.astral.sh/uv/), `dagster`, `dagster-webserver`, `duckdb` and `matplotlib`. The API client uses `urllib` and the SQLite source `sqlite3`, both from the standard library. It is a Python package with the `src` layout, built with `uv_build`, in the `dg` project layout: `definitions.py` loads `defs/` with `load_from_defs_folder`, and the helpers stay next to it.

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

The settings are constants in `src/dagster_hello_world/config.py`. None of them is a secret, so the project needs no `.env` file.

| Constant | What it is | Value |
| --- | --- | --- |
| `DUCKDB_PATH` | DuckDB file, ignored by Git | `temp/dagster_hello_world.duckdb` |
| `SQLITE_PATH` | SQLite source with city population and elevation | `data/city_facts.sqlite` |
| `DASHBOARD_PATH` | HTML report of `weather_dashboard`, ignored by Git | `output/weather_dashboard.html` |
| `OPEN_METEO_URL` | Open-Meteo historical weather (archive) API | `https://archive-api.open-meteo.com/v1/archive` |

The only setting read from the environment is the optional `ALERT_WEBHOOK_URL`, because a webhook URL usually contains a secret (see [Failure alerts](#failure-alerts)). `uv run python -m dagster_hello_world.config` prints whether it is set.

## Code Quality

Code quality is maintained through automated checks and linting using pre-commit. You can change the hooks in `.pre-commit-config.yaml`.

To trigger the pre-commit hooks without an actual commit you can run `uv run pre-commit run --all-files -v`.

It is also possible to run manually the individual tools:

- `uv run ruff check --fix`
- `uv run ruff format .`
- `uv run pyright .`

## Testing

Tests are implemented using `pytest` and coverage is tracked with `pytest-cov`. They need neither the internet nor any configuration file: the API is replaced by canned answers, and the databases and the dashboard go to temporary folders.

- `tests/test_smoke.py`: loads the definitions from `defs/` and materializes every asset and check.
- `tests/test_assets.py`: the six assets, their metadata and chart, rerunning a day, and a backfill in one run.
- `tests/test_checks.py`: the checks pass on good data and fail on missing temperatures, weather or city facts.
- `tests/test_automation.py`: the job, the executor, the automation, the sensors and the loading of `defs/`.
- `tests/test_resources.py`, `tests/test_dashboard.py`, `tests/test_alerts.py`, `tests/test_graph.py`, `tests/test_config.py`, `tests/test_seed_city_facts.py`: the resources, the HTML report, the failure alert, the asset graph, the settings and the SQLite seed.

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

Open [http://localhost:3000](http://localhost:3000) and go to **Assets**:

1. Select all the assets and click **Materialize selected**, then choose the day to download. For more days, backfill `raw_weather` (see [Backfilling past days](#backfilling-past-days)).
2. Click an asset to see its row count, its table preview and, for `city_summary`, the chart. The **Checks** tab of `daily_weather` shows the asset checks.
3. In **Automation**, turn on `default_automation_condition_sensor` for the daily updates, and `cities_csv_sensor`.

To keep the run history and the on/off state of the sensors, give Dagster a home and copy `dagster.yaml` there:

```bash
mkdir -p temp/dagster_home
cp dagster.yaml temp/dagster_home/
DAGSTER_HOME=$PWD/temp/dagster_home uv run dg dev
```

### Backfilling past days

The daily automation only downloads the latest day, so older days, from `FIRST_PARTITION_DATE` (2026-11-01) to yesterday, are filled with a backfill. To go further back, move `FIRST_PARTITION_DATE` back. The project uses the Open-Meteo [historical weather API](https://open-meteo.com/en/docs/historical-weather-api), which serves every day from 1940 to yesterday, for the daily run and for backfills.

A backfill is a single run, and `raw_weather` asks the API once per city for the whole range. Afterwards the downstream assets follow if the automation sensor is on; otherwise materialize them by hand.

In the UI: open **Assets**, click `raw_weather`, then **Materialize**, select the range of days (or **Missing** only) and click **Launch backfill**.

From the command line, without the web server (`raw_weather` first, because only it has the single-run backfill policy):

```bash
uv run dg launch --assets raw_weather --partition-range 2026-11-01...2026-11-30
uv run dg launch --assets daily_weather,city_summary,weather_dashboard
```

Use the same `DAGSTER_HOME` as `dg dev` to see these runs in the UI.

### The dashboard

After `weather_dashboard` has run, open `output/weather_dashboard.html` in a browser.

### Failure alerts

To get failed runs in Slack, export an incoming webhook URL in the shell and start `dg dev` from that same shell:

```bash
export ALERT_WEBHOOK_URL=https://hooks.slack.com/services/...
```

On Windows PowerShell:

```powershell
$env:ALERT_WEBHOOK_URL = "https://hooks.slack.com/services/..."
```

The project does not use a `.env` file, but `dg` and `dagster` read one if it is there and its values win over the shell, so delete a stray `.env` from an older version. To try the alert, move `data/city_facts.sqlite` away and launch `weather_job` from the UI (give it a partition). The sensor only sees runs launched by Dagster (UI, sensors, `dagster job launch`), not the ones of `dg launch`. Put the file back with `git checkout data/city_facts.sqlite`.

Other useful commands:

| Command | What it does |
| --- | --- |
| `uv run dg check defs` | Loads the definitions and checks them |
| `uv run dg list defs` | Lists the assets, the checks, the jobs, the sensors and the resources |
| `uv run dg launch --assets cities,city_facts` | Materializes assets from the command line, without the web server |
| `uv run python -m dagster_hello_world.definitions` | Prints the assets, the checks, the job and the sensors |
| `uv run python -m dagster_hello_world.graph` | Draws `images/asset-graph.png` |
| `uv run python -m dagster_hello_world.defs.resources` | Downloads yesterday's weather of Groningen, to try the API, and prints the city facts |
| `uv run python -m dagster_hello_world.defs.alerts` | Prints the sensor name and whether `ALERT_WEBHOOK_URL` is set |
| `uv run python -m dagster_hello_world.dashboard` | Renders a page with two invented cities, to try the layout |
| `uv run python -m dagster_hello_world.seed_city_facts` | Recreates `data/city_facts.sqlite` from `cities.csv` and the fixed sample values |

The DuckDB file is `temp/dagster_hello_world.duckdb`, for example `duckdb temp/dagster_hello_world.duckdb "SELECT * FROM city_summary"`. Close it before running Dagster again, because DuckDB allows one writer.

## Results

The asset graph of the project, drawn by `uv run python -m dagster_hello_world.graph`. `raw_weather`, in blue, has the daily partitions. After changing the assets, run it again and commit the new picture.

![Dagster asset graph](images/asset-graph.png)

The same lineage as exported by hand from the Global asset lineage page in `dg dev`, saved as `images/Global_asset_lineage.svg`. Nothing regenerates it, so after changing the assets export it again and commit the new file.

![Dagster global asset lineage](images/Global_asset_lineage.svg)

A screenshot of the Global Asset Lineage page in the Dagster UI, after materializing every asset and every partition of `raw_weather`:

![Dagster UI Global Asset Lineage](images/dagster_ui_asset_lineage.png)

The report of `weather_dashboard`, rewritten every time it runs. The screenshot is taken by hand, so after changing the dashboard take a new one and commit it as `images/weather-dashboard.png`:

![Weather dashboard](images/weather-dashboard.png)

`city_summary` after a backfill of all the days from 2026-11-01 to 2026-12-02 (32 days):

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
