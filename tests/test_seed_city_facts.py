"""Tests of the seed that creates data/city_facts.sqlite."""

import csv
import runpy
import sqlite3
from pathlib import Path

import pytest

from dagster_hello_world import config
from dagster_hello_world.seed_city_facts import CITY_FACTS, seed


def read_facts(path: Path) -> list[tuple]:
    connection = sqlite3.connect(path)
    try:
        return connection.execute(
            "SELECT city, country, population, elevation FROM city_facts ORDER BY city"
        ).fetchall()
    finally:
        connection.close()


def test_committed_sqlite_has_a_row_for_every_city() -> None:
    """The file in data/ is committed, so the project runs without running the seed first."""
    with config.CITIES_CSV.open(encoding="utf-8") as file:
        cities = list(csv.DictReader(file))
    rows = read_facts(config.SQLITE_PATH)
    assert {city["name"] for city in cities} == {row[0] for row in rows}
    for city, country, population, elevation in rows:
        assert (population, elevation) == CITY_FACTS[city]
        assert country == next(item["country"] for item in cities if item["name"] == city)


def test_seed_writes_one_row_per_city(tmp_path: Path) -> None:
    cities = tmp_path / "cities.csv"
    cities.write_text(
        "name,country,latitude,longitude\nAlpha,Italy,40.0,10.0\nBeta,Norway,60.0,11.0\n",
        encoding="utf-8",
    )
    facts = {"Alpha": (100_000, 50), "Beta": (200_000, 15)}
    sqlite_path = tmp_path / "city_facts.sqlite"

    rows = seed(sqlite_path, cities, facts)

    assert sqlite_path.is_file()
    assert (
        rows
        == read_facts(sqlite_path)
        == [
            ("Alpha", "Italy", 100_000, 50),
            ("Beta", "Norway", 200_000, 15),
        ]
    )


def test_seed_replaces_an_existing_file(tmp_path: Path) -> None:
    cities = tmp_path / "cities.csv"
    cities.write_text(
        "name,country,latitude,longitude\nAlpha,Italy,40.0,10.0\n",
        encoding="utf-8",
    )
    sqlite_path = tmp_path / "city_facts.sqlite"
    seed(sqlite_path, cities, {"Alpha": (1, 1)})
    cities.write_text(
        "name,country,latitude,longitude\nBeta,Norway,60.0,11.0\n",
        encoding="utf-8",
    )

    seed(sqlite_path, cities, {"Beta": (200_000, 15)})

    assert read_facts(sqlite_path) == [("Beta", "Norway", 200_000, 15)]


def test_seed_raises_when_a_city_has_no_facts(tmp_path: Path) -> None:
    cities = tmp_path / "cities.csv"
    cities.write_text(
        "name,country,latitude,longitude\nAlpha,Italy,40.0,10.0\n",
        encoding="utf-8",
    )

    with pytest.raises(KeyError, match="No population and elevation for Alpha"):
        seed(tmp_path / "city_facts.sqlite", cities, facts={})


def test_python_dash_m_writes_the_configured_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    cities = tmp_path / "cities.csv"
    cities.write_text(
        "name,country,latitude,longitude\nGroningen,Netherlands,53.22,6.57\n",
        encoding="utf-8",
    )
    sqlite_path = tmp_path / "city_facts.sqlite"
    monkeypatch.setattr(config, "CITIES_CSV", cities)
    monkeypatch.setattr(config, "SQLITE_PATH", sqlite_path)

    runpy.run_module("dagster_hello_world.seed_city_facts", run_name="__main__")

    assert read_facts(sqlite_path) == [("Groningen", "Netherlands", *CITY_FACTS["Groningen"])]
    output = capsys.readouterr().out
    assert str(sqlite_path) in output
    assert "Groningen" in output
