# Dagster Hello World

## TODO

Overview of the status of the tasks of this project.

## Tasks

### To do

- [ ] Add a Medium story and a Blogspot post about the project
- [ ] Add a screenshot of the Dagster UI to the README
- [ ] Add more cities, or more daily values such as the wind speed

### In Progress

- [ ] None

### Done ✓

- [x] Project initialization
- [x] Weather assets with DuckDB: `cities`, `raw_weather`, `daily_weather` and `city_summary`
- [x] Row count, table preview and chart as asset metadata
- [x] Asset checks `no_null_temperatures` and `every_city_present`
- [x] Daily partitions with a single-run backfill
- [x] Job, daily schedule and `cities.csv` sensor
- [x] Resources for DuckDB and the Open-Meteo API
- [x] Local configuration in `.env` and `config.py`
- [x] Asset graph picture
- [x] Use uv and pre-commit
- [x] Add CI
