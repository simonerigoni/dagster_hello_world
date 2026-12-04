# Seed the SQLite source
#
# python -m dagster_hello_world.seed_city_facts

import csv
import sqlite3
from pathlib import Path

from dagster_hello_world import config

# Approximate population and elevation (metres) of each city in data/cities.csv.
# Fixed values, so the committed file is stable and the project runs offline.
CITY_FACTS = {
    "Groningen": (238_000, 7),
    "Milan": (1_372_000, 120),
    "Zurich": (436_000, 408),
    "Lisbon": (567_000, 2),
    "Oslo": (709_000, 23),
}


def seed(
    sqlite_path: Path,
    cities_csv: Path,
    facts: dict[str, tuple[int, int]] = CITY_FACTS,
) -> list[tuple[str, str, int, int]]:
    """Create city_facts.sqlite with one row for every city in the CSV."""
    rows: list[tuple[str, str, int, int]] = []
    with cities_csv.open(encoding="utf-8") as file:
        for city in csv.DictReader(file):
            name = city["name"]
            if name not in facts:
                raise KeyError(f"No population and elevation for {name}")
            population, elevation = facts[name]
            rows.append((name, city["country"], population, elevation))

    sqlite_path.parent.mkdir(parents=True, exist_ok=True)
    # Replace the file, so a second run never keeps cities that left the CSV
    sqlite_path.unlink(missing_ok=True)
    connection = sqlite3.connect(sqlite_path)
    try:
        connection.execute(
            "CREATE TABLE city_facts ("
            "city TEXT NOT NULL, country TEXT NOT NULL, "
            "population INTEGER NOT NULL, elevation INTEGER NOT NULL)"
        )
        connection.executemany("INSERT INTO city_facts VALUES (?, ?, ?, ?)", rows)
        connection.commit()
    finally:
        connection.close()
    return rows


if __name__ == "__main__":
    rows = seed(config.SQLITE_PATH, config.CITIES_CSV)
    print(f"Wrote {config.SQLITE_PATH}")
    for city, country, population, elevation in rows:
        print(f"{city}, {country}: population={population}, elevation={elevation}")
