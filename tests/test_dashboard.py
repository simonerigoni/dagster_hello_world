"""Tests of the HTML report: the page is built from plain rows, so no Dagster is needed."""

import runpy
from datetime import date

import pytest
from matplotlib.figure import Figure

from dagster_hello_world.dashboard import city_chart, png_data_uri, render_dashboard

PNG_URI = "data:image/png;base64,"

# city, country, population, elevation, days, temperature_min, temperature_max,
# temperature_avg, precipitation_total
SUMMARY = [
    ("Alpha", "Italy", 100_000, 50, 2, 10.0, 20.0, 15.0, 2.0),
    ("Beta", "Norway", 200_000, 15, 2, 15.0, 30.0, 22.5, 2.0),
]
# city, day, temperature_max, temperature_min, temperature_avg
DAILY = [
    ("Alpha", date(2026, 11, 2), 20.0, 10.0, 15.0),
    ("Alpha", date(2026, 11, 3), 18.0, 9.0, 13.5),
    ("Beta", date(2026, 11, 2), 30.0, 15.0, 22.5),
    ("Beta", date(2026, 11, 3), 28.0, 14.0, 21.0),
]


def test_png_data_uri_is_a_png() -> None:
    assert png_data_uri(Figure()).startswith(PNG_URI)


def test_city_chart_draws_the_days_of_one_city() -> None:
    assert city_chart("Alpha", [row[1:] for row in DAILY[:2]]).startswith(PNG_URI)


def test_dashboard_has_the_summary_table() -> None:
    page = render_dashboard(SUMMARY, DAILY, generated_at="2026-12-04 13:00 UTC")
    for text in ["<table>", "Population", "Elevation (m)", "100,000", "200,000", "Norway", "22.5"]:
        assert text in page
    assert "Generated on 2026-12-04 13:00 UTC" in page


def test_dashboard_has_one_chart_per_city() -> None:
    page = render_dashboard(SUMMARY, DAILY, generated_at="now")
    assert page.count('<img alt="Temperatures of ') == 2
    assert page.count(PNG_URI) == 2


def test_dashboard_is_self_contained() -> None:
    """One file that works offline and can be mailed: no links, scripts or remote images."""
    page = render_dashboard(SUMMARY, DAILY, generated_at="now")
    assert "http" not in page
    assert "<script" not in page
    assert "<link" not in page


def test_dashboard_escapes_city_names() -> None:
    summary = [("<b>Q&A</b>", "Italy", 1, 1, 1, 1.0, 1.0, 1.0, 0.0)]
    daily = [("<b>Q&A</b>", date(2026, 11, 2), 1.0, 1.0, 1.0)]
    page = render_dashboard(summary, daily, generated_at="now")
    assert "<b>Q&A</b>" not in page
    assert "&lt;b&gt;Q&amp;A&lt;/b&gt;" in page


def test_dashboard_shows_a_dash_for_a_missing_fact() -> None:
    """A city that is not in city_facts has no population or elevation, the page still works."""
    summary = [("Alpha", "Italy", None, None, 2, 10.0, 20.0, 15.0, 2.0)]
    page = render_dashboard(summary, DAILY[:2], generated_at="now")
    assert "<td>–</td>" in page


def test_dashboard_skips_the_chart_of_a_city_without_temperatures() -> None:
    """The API sends null for a day without data, the no_null_temperatures check reports it."""
    summary = [("Alpha", "Italy", 1, 1, 1, None, None, None, 0.0)]
    daily = [("Alpha", date(2026, 11, 2), None, None, None)]
    page = render_dashboard(summary, daily, generated_at="now")
    assert PNG_URI not in page
    assert "No temperatures yet" in page


def test_python_dash_m_renders_a_sample_page(capsys: pytest.CaptureFixture[str]) -> None:
    runpy.run_module("dagster_hello_world.dashboard", run_name="__main__")
    output = capsys.readouterr().out
    assert output.startswith("Sample dashboard: 2 cities, ")
    assert output.endswith(" characters of HTML\n")
