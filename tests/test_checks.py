"""Tests of the asset checks on daily_weather and city_facts."""

import runpy
from collections.abc import Callable
from pathlib import Path

import dagster as dg
import pytest

from dagster_hello_world.defs.assets import cities, city_facts, daily_weather
from dagster_hello_world.defs.checks import all_checks
from dagster_hello_world.defs.resources import DuckDBResource, SQLiteResource
from tests.conftest import FakeOpenMeteo

Materialize = Callable[..., dg.ExecuteInProcessResult]


def check_results(result: dg.ExecuteInProcessResult) -> dict[str, dg.AssetCheckEvaluation]:
    return {
        evaluation.check_name: evaluation for evaluation in result.get_asset_check_evaluations()
    }


def test_both_checks_pass_on_good_data(materialize_weather: Materialize) -> None:
    results = check_results(materialize_weather())
    assert set(results) == {"no_null_temperatures", "every_city_present", "every_city_has_facts"}
    assert all(evaluation.passed for evaluation in results.values())


def test_no_null_temperatures_fails_when_the_api_has_no_temperatures(
    materialize_weather: Materialize,
) -> None:
    # A failed check does not stop the run, the data is kept and the check reports the problem
    result = materialize_weather(open_meteo=FakeOpenMeteo(missing_temperatures=True))
    evaluation = check_results(result)["no_null_temperatures"]
    assert not evaluation.passed
    assert evaluation.metadata["null_rows"].value == 2


def test_every_city_present_fails_for_a_city_without_weather(
    materialize_weather: Materialize,
    database: DuckDBResource,
    cities_csv: Path,
    sqlite: SQLiteResource,
) -> None:
    materialize_weather()
    # A new city that has no weather yet, as after editing cities.csv
    with cities_csv.open("a", encoding="utf-8") as file:
        file.write("Gamma,Italy,45.0,9.0\n")

    result = dg.materialize(
        [cities, daily_weather, *all_checks],
        resources={"database": database, "sqlite": sqlite},
    )

    evaluation = check_results(result)["every_city_present"]
    assert not evaluation.passed
    assert evaluation.metadata["missing_cities"].value == "Gamma"


def test_every_city_has_facts_fails_for_a_city_without_a_row(
    materialize_weather: Materialize,
    database: DuckDBResource,
    cities_csv: Path,
    sqlite: SQLiteResource,
) -> None:
    materialize_weather()
    # A new city that is not in the SQLite file yet
    with cities_csv.open("a", encoding="utf-8") as file:
        file.write("Gamma,Italy,45.0,9.0\n")

    result = dg.materialize(
        [cities, city_facts, *all_checks],
        resources={"database": database, "sqlite": sqlite},
    )

    evaluation = check_results(result)["every_city_has_facts"]
    assert not evaluation.passed
    assert evaluation.metadata["missing_cities"].value == "Gamma"


def test_python_dash_m_prints_the_checks(capsys: pytest.CaptureFixture[str]) -> None:
    runpy.run_module("dagster_hello_world.defs.checks", run_name="__main__")
    assert capsys.readouterr().out.splitlines() == [
        "daily_weather: no_null_temperatures",
        "daily_weather: every_city_present",
        "city_facts: every_city_has_facts",
    ]
