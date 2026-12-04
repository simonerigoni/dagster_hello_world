# Dagster Hello World

## Data

This folder contains the data used by the project.

* **cities.csv**: one row per city, with `name`, `country`, `latitude` and `longitude`. It is the only input file, and the `cities` asset loads it into DuckDB. Add a row to get the weather of one more city: the `cities_csv_sensor` notices that the file changed and starts a run for the latest day. Backfill the older days of the new city from the UI.

The weather is not stored in this folder. The `raw_weather` asset downloads it from the [Open-Meteo](https://open-meteo.com/) historical weather API, which is free and needs no API key. For every city and every day it asks for:

* **temperature_2m_max**: the highest temperature of the day in °C
* **temperature_2m_min**: the lowest temperature of the day in °C
* **precipitation_sum**: the rain, snow and showers of the day in mm

The days are UTC days. When Open-Meteo has no data for a day yet, it returns `null` values: the `no_null_temperatures` check reports them.

The downloaded data goes to the local DuckDB file `temp/dagster_hello_world.duckdb`, which is ignored by Git. The path can be changed with `DUCKDB_PATH` in `.env`.
