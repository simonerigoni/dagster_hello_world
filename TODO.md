# Dagster Hello World

## TODO

Overview of the status of the tasks of this project.

## Tasks

### To do

- [ ] Add a Medium story and a Blogspot post about the project
- [ ] Add more cities (also add them to `CITY_FACTS` and re-run the seed), or more daily values such as the wind speed

### In Progress

- [ ] None

### Done ✓

- [x] Project initialization
- [x] Weather assets with DuckDB: `cities`, `city_facts`, `raw_weather`, `daily_weather` and `city_summary`
- [x] Row count, table preview and chart as asset metadata
- [x] Asset checks `no_null_temperatures`, `every_city_present` and `every_city_has_facts`
- [x] Daily partitions with a single-run backfill
- [x] Job and `cities.csv` sensor
- [x] Resources for DuckDB, SQLite and the Open-Meteo API
- [x] SQLite source `data/city_facts.sqlite` with population and elevation, and a seed to recreate it
- [x] Configuration as constants in `config.py`, no `.env` file
- [x] Asset graph picture
- [x] Use uv and pre-commit
- [x] Add CI
- [x] Freshness policy on `raw_weather` and `city_summary`
- [x] Run failure sensor `run_failure_alert` with an optional webhook
- [x] `weather_dashboard` asset with a static HTML report
- [x] Dagster project layout of the `dg` CLI, with a `defs/` folder
- [x] Declarative automation instead of the daily schedule
- [x] Backfill of past days from the Open-Meteo archive API, one call per city
- [x] `dg check defs` in CI and an end-to-end smoke test
- [x] Screenshot of the Dagster UI in the README
