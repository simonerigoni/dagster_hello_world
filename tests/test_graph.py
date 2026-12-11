"""Tests of the asset graph picture."""

import runpy
from pathlib import Path

import pytest

from dagster_hello_world import config
from dagster_hello_world.graph import assign_columns, draw, load_graph

PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"


def test_assign_columns_puts_a_node_right_of_its_furthest_parent() -> None:
    # c depends on a directly and through b, so it goes after b
    edges = [("a", "b"), ("b", "c"), ("a", "c")]
    assert assign_columns(["a", "b", "c"], edges) == {"a": 0, "b": 1, "c": 2}


def test_load_graph_describes_the_six_assets() -> None:
    nodes, edges = load_graph()
    assert nodes == {
        "cities": "",
        "city_facts": "1 check",
        "raw_weather": "daily partitions",
        "daily_weather": "2 checks",
        "city_summary": "",
        "weather_dashboard": "",
    }
    assert edges == [
        ("cities", "daily_weather"),
        ("cities", "raw_weather"),
        ("city_facts", "city_summary"),
        ("city_summary", "weather_dashboard"),
        ("daily_weather", "city_summary"),
        ("daily_weather", "weather_dashboard"),
        ("raw_weather", "daily_weather"),
    ]


def test_draw_writes_a_png(tmp_path: Path) -> None:
    nodes, edges = load_graph()
    picture = tmp_path / "graph.png"
    draw(nodes, edges, picture)
    assert picture.read_bytes().startswith(PNG_SIGNATURE)


def test_python_dash_m_draws_the_picture(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    picture = tmp_path / "images" / "asset-graph.png"
    monkeypatch.setattr(config, "ASSET_GRAPH_PNG", picture)
    runpy.run_module("dagster_hello_world.graph", run_name="__main__")
    assert picture.read_bytes().startswith(PNG_SIGNATURE)
    assert capsys.readouterr().out.strip() == f"Wrote {picture}"
