"""Tests of the asset graph picture."""

import runpy
import sys
from pathlib import Path

import numpy as np
import pytest

from dagster_hello_world import config
from dagster_hello_world.graph import assign_columns, assign_rows, draw, graph_layout, load_graph

PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"


def test_assign_columns_puts_a_node_right_of_its_furthest_parent() -> None:
    # c depends on a directly and through b, so it goes after b
    edges = [("a", "b"), ("b", "c"), ("a", "c")]
    assert assign_columns(["a", "b", "c"], edges) == {"a": 0, "b": 1, "c": 2}


def test_nodes_with_slack_move_right_next_to_their_nearest_child() -> None:
    """city_facts has no parents, so it moves right to the column before city_summary."""
    nodes, edges = load_graph()
    assert assign_columns(list(nodes), edges) == {
        "cities": 0,
        "raw_weather": 1,
        "daily_weather": 2,
        "city_facts": 2,
        "city_summary": 3,
        "weather_dashboard": 4,
    }


def test_rows_zigzag_so_the_long_edges_pass_above_the_skipped_nodes() -> None:
    """Row 0 is the top. cities, daily_weather and weather_dashboard are on the top row, so the
    two edges that skip a column are straight horizontal lines above raw_weather and city_summary.
    city_facts is below daily_weather, next to city_summary."""
    nodes, edges = load_graph()
    column = assign_columns(list(nodes), edges)
    row = assign_rows(list(nodes), edges, column)
    assert {row[name] for name in ["cities", "daily_weather", "weather_dashboard"]} == {0}
    assert {row[name] for name in ["raw_weather", "city_facts", "city_summary"]} == {1}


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


def segments_cross(a: tuple, b: tuple, c: tuple, d: tuple) -> bool:
    """True when the segments a-b and c-d touch or cross."""

    def side(p: tuple, q: tuple, r: tuple) -> float:
        return (q[0] - p[0]) * (r[1] - p[1]) - (q[1] - p[1]) * (r[0] - p[0])

    def on_segment(p: tuple, q: tuple, r: tuple) -> bool:
        return min(p[0], r[0]) <= q[0] <= max(p[0], r[0]) and min(p[1], r[1]) <= q[1] <= max(
            p[1], r[1]
        )

    d1, d2 = side(c, d, a), side(c, d, b)
    d3, d4 = side(a, b, c), side(a, b, d)
    if ((d1 > 0) != (d2 > 0)) and ((d3 > 0) != (d4 > 0)):
        return True
    return (
        (d1 == 0 and on_segment(c, a, d))
        or (d2 == 0 and on_segment(c, b, d))
        or (d3 == 0 and on_segment(a, c, b))
        or (d4 == 0 and on_segment(a, d, b))
    )


def segment_hits_box(start: tuple, end: tuple, box: tuple) -> bool:
    """True when the segment touches the box (left, bottom, right, top)."""
    left, bottom, right, top = box
    inside = lambda p: left <= p[0] <= right and bottom <= p[1] <= top  # noqa: E731
    if inside(start) or inside(end):
        return True
    corners = [(left, bottom), (right, bottom), (right, top), (left, top)]
    return any(segments_cross(start, end, corners[i], corners[(i + 1) % 4]) for i in range(4))


def edges_over_nodes(nodes: dict, edges: list) -> list:
    """The pairs (edge, node) where an edge of the drawn picture runs over a node it does not join."""
    boxes, routes = graph_layout(nodes, edges)
    hits = []
    for (parent, child), points in routes.items():
        for name, box in boxes.items():
            if name in (parent, child):
                continue
            for start, end in zip(points, points[1:], strict=False):
                if segment_hits_box(start, end, box):
                    hits.append(((parent, child), name))
    return hits


def test_no_edge_of_the_real_graph_runs_over_or_behind_a_node() -> None:
    nodes, edges = load_graph()
    assert edges_over_nodes(nodes, edges) == []


def test_arrows_are_drawn_above_the_boxes_so_arrowheads_stay_visible(tmp_path: Path) -> None:
    nodes, edges = load_graph()
    picture = tmp_path / "graph.png"
    figure = draw(nodes, edges, picture)
    arrows = [patch for patch in figure.axes[0].patches]
    boxes = [box for text in figure.axes[0].texts if (box := text.get_bbox_patch()) is not None]
    assert arrows and len(boxes) == len(figure.axes[0].texts)
    assert min(arrow.get_zorder() for arrow in arrows) > max(box.get_zorder() for box in boxes)


def test_every_edge_is_a_straight_line_between_its_two_nodes() -> None:
    nodes, edges = load_graph()
    boxes, routes = graph_layout(nodes, edges)
    assert sorted(routes) == edges
    for (parent, child), points in routes.items():
        assert len(points) == 2
        assert segment_hits_box(points[0], points[0], boxes[parent])
        assert segment_hits_box(points[1], points[1], boxes[child])


def on_border(point: tuple, box: tuple, tolerance: float = 0.005) -> bool:
    """True when the point lies on one of the four sides of the box, within the tolerance."""
    left, bottom, right, top = box
    x, y = point
    within_x = left - tolerance <= x <= right + tolerance
    within_y = bottom - tolerance <= y <= top + tolerance
    on_side = min(abs(x - left), abs(x - right)) <= tolerance
    on_top_or_bottom = min(abs(y - bottom), abs(y - top)) <= tolerance
    return within_x and within_y and (on_side or on_top_or_bottom)


def drawn_boxes(figure) -> dict[str, tuple]:
    """The box of every node as it is drawn, in data coordinates."""
    ax = figure.axes[0]
    renderer = figure.canvas.get_renderer()
    boxes = {}
    for text in ax.texts:
        extent = (
            text.get_bbox_patch().get_window_extent(renderer).transformed(ax.transData.inverted())
        )
        boxes[text.get_text().split("\n")[0]] = (extent.x0, extent.y0, extent.x1, extent.y1)
    return boxes


def test_arrow_starts_and_tips_touch_the_box_borders_without_entering(
    tmp_path: Path,
) -> None:
    """The start of each drawn arrow lies on the border of its parent, and the tip of its head,
    not the end of the line inside the head, lies on the border of its child."""
    nodes, edges = load_graph()
    figure = draw(nodes, edges, tmp_path / "graph.png")
    figure.canvas.draw()
    boxes = drawn_boxes(figure)
    _, routes = graph_layout(nodes, edges)
    patches = figure.axes[0].patches
    assert len(patches) == len(edges)
    for (parent, child), patch in zip(routes, patches, strict=True):
        # The path of the drawn arrow, in data coordinates: its first point is the start of
        # the line, and the middle point of the arrow head (the fifth point) is its tip
        vertices = patch.get_path().vertices
        points = [(float(x), float(y)) for x, y in np.asarray(vertices)]
        start, tip = points[0], points[4]
        assert on_border(tuple(start), boxes[parent]), (
            parent,
            child,
            "start",
            start,
            boxes[parent],
        )
        assert on_border(tuple(tip), boxes[child]), (parent, child, "tip", tip, boxes[child])


def test_segment_hits_box_detects_a_segment_through_a_box() -> None:
    box = (0, 0, 2, 2)
    assert segment_hits_box((-1, 1), (3, 1), box)  # straight through
    assert segment_hits_box((1, 1), (1, 1), box)  # a point inside
    assert segment_hits_box((-1, -1), (1, 1), box)  # enters through a corner
    assert not segment_hits_box((-1, 3), (3, 3), box)  # passes above
    assert not segment_hits_box((3, -1), (3, 3), box)  # passes beside
    assert segment_hits_box((-1, 0), (3, 0), box)  # lies on the bottom side, both ends outside


def test_assign_rows_fails_when_no_choice_of_rows_is_clear() -> None:
    """a is in column 0 and c in column 2, and column 1 is full: b0 and b1 take both rows, so
    a to c cannot pass either of them. Raising is better than drawing the arrow behind a box."""
    names = ["a", "b0", "b1", "c"]
    edges = [("a", "b0"), ("a", "b1"), ("b0", "c"), ("b1", "c"), ("a", "c")]
    column = assign_columns(names, edges)
    assert column == {"a": 0, "b0": 1, "b1": 1, "c": 2}
    with pytest.raises(ValueError, match="No choice of rows"):
        assign_rows(names, edges, column)


def test_assign_rows_keeps_the_preferred_rows_when_they_are_clear() -> None:
    # A simple chain has no edge that skips a column
    edges = [("a", "b"), ("b", "c")]
    column = assign_columns(["a", "b", "c"], edges)
    assert assign_rows(["a", "b", "c"], edges, column) == {"a": 0, "b": 0, "c": 0}


def test_edges_over_nodes_reports_an_edge_that_runs_over_a_node(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Three boxes in a row, and the edge from the left one to the right one runs over the middle."""
    boxes = {"a": (0, 0, 1, 1), "b": (2, 0, 3, 1), "c": (4, 0, 5, 1)}
    routes = {("a", "c"): [(1, 0.5), (4, 0.5)]}
    monkeypatch.setattr(sys.modules[__name__], "graph_layout", lambda nodes, edges: (boxes, routes))
    assert edges_over_nodes({"a": "", "b": "", "c": ""}, [("a", "c")]) == [(("a", "c"), "b")]
