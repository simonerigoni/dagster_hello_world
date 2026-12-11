# Asset checks
#
# python -m dagster_hello_world.defs.checks

import dagster as dg

from dagster_hello_world.defs.assets import cities, city_facts, daily_weather
from dagster_hello_world.defs.resources import DuckDBResource


@dg.asset_check(asset=daily_weather)
def no_null_temperatures(database: DuckDBResource) -> dg.AssetCheckResult:
    """Every day has a highest and a lowest temperature."""
    with database.connect() as connection:
        row = connection.execute(
            "SELECT count(*) FROM daily_weather "
            "WHERE temperature_max IS NULL OR temperature_min IS NULL"
        ).fetchone()
    null_rows = row[0] if row else 0
    return dg.AssetCheckResult(passed=null_rows == 0, metadata={"null_rows": null_rows})


@dg.asset_check(asset=daily_weather)
def every_city_present(database: DuckDBResource) -> dg.AssetCheckResult:
    """Every city of cities.csv has weather. A new city has none until its first run."""
    with database.connect() as connection:
        rows = connection.execute(
            "SELECT name FROM cities WHERE name NOT IN (SELECT city FROM daily_weather) "
            "ORDER BY name"
        ).fetchall()
    missing = [name for (name,) in rows]
    return dg.AssetCheckResult(passed=not missing, metadata={"missing_cities": ", ".join(missing)})


@dg.asset_check(asset=city_facts, additional_deps=[cities])
def every_city_has_facts(database: DuckDBResource) -> dg.AssetCheckResult:
    """Every city of cities.csv has a row in city_facts."""
    with database.connect() as connection:
        rows = connection.execute(
            "SELECT name FROM cities WHERE name NOT IN (SELECT city FROM city_facts) ORDER BY name"
        ).fetchall()
    missing = [name for (name,) in rows]
    return dg.AssetCheckResult(passed=not missing, metadata={"missing_cities": ", ".join(missing)})


all_checks = [no_null_temperatures, every_city_present, every_city_has_facts]

if __name__ == "__main__":
    for check in all_checks:
        for key in check.check_keys:
            print(f"{key.asset_key.to_user_string()}: {key.name}")
