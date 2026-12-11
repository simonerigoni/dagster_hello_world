# Asset graph picture
#
# python -m dagster_hello_world.graph
"""Draw the asset graph with matplotlib, for the README. It looks like the graph of the Dagster UI."""

from itertools import permutations
from pathlib import Path

from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
from matplotlib.patches import FancyArrowPatch

from dagster_hello_world import config
from dagster_hello_world.definitions import defs as load_definitions

PARTITIONED_COLOR = "#a9d5f5"
OTHER_COLOR = "#d9d9d9"
EDGE_COLOR = "#555555"

# Distances in inches, so they look the same whatever the size of the picture
COLUMN_GAP = 0.8  # space between two columns, where the arrows are drawn
ROW_GAP = 0.35  # space between two rows of the same column

ARROW_LINEWIDTH = 1.2  # points
# The filled head "-|>" of matplotlib ends a little before the end of its path, because the
# line cap would otherwise stick out past the tip. Move the end of the path forward by this
# distance, in inches, so the tip of the head lands on the border of the child box.
# It is half the line width divided by the sine of the head angle (head 0.4 long, 0.2 wide,
# times the mutation scale 16), and one point is 1/72 inch.
ARROW_TIP_SETBACK = 0.5 * ARROW_LINEWIDTH / (3.2 / (6.4**2 + 3.2**2) ** 0.5) / 72

Box = tuple[float, float, float, float]  # left, bottom, right, top, in inches
Point = tuple[float, float]


def load_graph() -> tuple[dict[str, str], list[tuple[str, str]]]:
    """Return the assets, with a short description each, and the dependencies between them."""
    graph = load_definitions().resolve_asset_graph()
    nodes = {}
    edges = []
    for key in graph.get_all_asset_keys():
        asset = graph.get(key)
        name = key.to_user_string()
        checks = sum(1 for check_key in graph.asset_check_keys if check_key.asset_key == key)
        details = []
        if asset.partitions_def:
            details.append("daily partitions")
        if checks:
            details.append("1 check" if checks == 1 else f"{checks} checks")
        nodes[name] = ", ".join(details)
        edges.extend((parent.to_user_string(), name) for parent in asset.parent_keys)
    return nodes, sorted(edges)


def assign_columns(names: list[str], edges: list[tuple[str, str]]) -> dict[str, int]:
    """Put each node one column to the right of its furthest parent.

    A node with slack, such as a source whose children are further right, then moves right to
    one column before its nearest child, so its arrows stay short.
    """
    column = {name: 0 for name in names}
    for _ in names:
        for parent, child in edges:
            column[child] = max(column[child], column[parent] + 1)
    for name in names:
        children = [column[child] for parent, child in edges if parent == name]
        if children:
            column[name] = max(column[name], min(children) - 1)
    return column


def preferred_rows(
    names: list[str], edges: list[tuple[str, str]], column: dict[str, int]
) -> dict[str, int]:
    """Number the nodes of each column from the top, close to the average row of their parents.

    Nodes without parents count as row 0, ties are sorted by name. This keeps the arrows short
    and avoids most crossings.
    """
    row: dict[str, int] = {}
    for col in sorted(set(column.values())):

        def key(name: str) -> tuple[float, str]:
            parents = [row[parent] for parent, child in edges if child == name and parent in row]
            return (sum(parents) / len(parents) if parents else 0.0, name)

        for index, name in enumerate(sorted((n for n in names if column[n] == col), key=key)):
            row[name] = index
    return row


def long_edges_hit_a_row(
    names: list[str], edges: list[tuple[str, str]], column: dict[str, int], row: dict[str, int]
) -> bool:
    """True when an edge that skips a column passes through the row of a node in a skipped column.

    Such an edge is a straight line, so a skipped node on its way has to sit on another row.
    """
    for parent, child in edges:
        low, high = sorted((row[parent], row[child]))
        for name in names:
            skipped = column[parent] < column[name] < column[child]
            if skipped and low <= row[name] <= high:
                return True
    return False


def row_choices(names: list[str], column: dict[str, int]) -> list[dict[str, int]]:
    """Every way to give the nodes of each column different rows, starting from row 0 at the top.

    A column may leave a row empty, so a single node can move down and let a long edge pass above.
    """
    rows = max(sum(1 for other in names if column[other] == col) for col in set(column.values()))
    choices: list[dict[str, int]] = [{}]
    for col in sorted(set(column.values())):
        members = sorted(name for name in names if column[name] == col)
        choices = [
            choice | dict(zip(members, picked, strict=True))
            for choice in choices
            for picked in permutations(range(rows), len(members))
        ]
    return choices


def assign_rows(
    names: list[str], edges: list[tuple[str, str]], column: dict[str, int]
) -> dict[str, int]:
    """Choose the rows so that no straight edge runs through a node of a skipped column.

    Start from the preferred rows. If a long edge hits a node, try every other choice. A layout
    and its mirror image can both be clear, so keep the nodes of the left columns as high as
    possible: the long edges then run along the top.
    """
    preferred = preferred_rows(names, edges, column)
    if not long_edges_hit_a_row(names, edges, column, preferred):
        return preferred

    def rank(choice: dict[str, int]) -> tuple:
        by_column = sorted(names, key=lambda name: (column[name], name))
        return ([choice[name] for name in by_column],)

    clear = [
        choice
        for choice in row_choices(names, column)
        if not long_edges_hit_a_row(names, edges, column, choice)
    ]
    if not clear:
        raise ValueError("No choice of rows keeps every straight edge clear of the nodes")
    return min(clear, key=rank)


def _draw_nodes(nodes: dict[str, str], edges: list[tuple[str, str]]) -> tuple:
    """Place the nodes in columns and rows and draw their boxes. Return the figure and the boxes."""
    column = assign_columns(list(nodes), edges)
    row = assign_rows(list(nodes), edges, column)

    figure = Figure(figsize=(12, 4))
    # A canvas that can measure the boxes, without a window
    canvas = FigureCanvasAgg(figure)
    # The axes fill the whole figure, so one data unit is one inch and the boxes keep the
    # size they were measured with. Otherwise the drawn boxes are bigger than the measured
    # ones, and the arrows end inside them
    axes = figure.add_axes((0, 0, 1, 1))
    axes.axis("off")
    texts = {}
    for name, details in nodes.items():
        color = PARTITIONED_COLOR if "partitions" in details else OTHER_COLOR
        texts[name] = axes.text(
            0,
            0,
            f"{name}\n{details}".strip(),
            ha="center",
            va="center",
            fontsize=11,
            bbox={"boxstyle": "round,pad=0.7", "facecolor": color, "edgecolor": EDGE_COLOR},
        )

    # Give the boxes plain floats. With numpy floats, a point on a border can land a tiny bit
    # outside it, and the tests that check where an arrow touches a box would fail
    def inches(pixels: float) -> float:
        return float(pixels) / figure.dpi

    # The size of a box depends on its text, so measure the boxes before placing them
    figure.canvas.draw()
    renderer = canvas.get_renderer()
    size = {}
    for name, text in texts.items():
        extent = text.get_bbox_patch().get_window_extent(renderer)
        size[name] = (inches(extent.width), inches(extent.height))

    columns = max(column.values()) + 1
    column_width = [
        max(size[name][0] for name in nodes if column[name] == col) for col in range(columns)
    ]
    row_height = max(height for _, height in size.values())
    column_left = [0.0]
    for width in column_width[:-1]:
        column_left.append(column_left[-1] + width + COLUMN_GAP)

    boxes: dict[str, Box] = {}
    for name in nodes:
        width, height = size[name]
        center_x = column_left[column[name]] + column_width[column[name]] / 2
        # Row 0 is the top, and the same row has the same height in every column
        center_y = -row[name] * (row_height + ROW_GAP)
        texts[name].set_position((center_x, center_y))
        boxes[name] = (
            center_x - width / 2,
            center_y - height / 2,
            center_x + width / 2,
            center_y + height / 2,
        )
    return figure, axes, boxes


def _edge_point(box: Box, towards: Point) -> Point:
    """Where the straight line from the center of the box towards a point leaves the box."""
    center = ((box[0] + box[2]) / 2, (box[1] + box[3]) / 2)
    dx, dy = towards[0] - center[0], towards[1] - center[1]
    half_width, half_height = (box[2] - box[0]) / 2, (box[3] - box[1]) / 2
    scale = min(
        half_width / abs(dx) if dx else float("inf"),
        half_height / abs(dy) if dy else float("inf"),
    )
    # Rounding can put the point a tiny bit outside the box, so keep it within the borders
    x = min(max(center[0] + dx * scale, box[0]), box[2])
    y = min(max(center[1] + dy * scale, box[1]), box[3])
    return (x, y)


def _routes(
    boxes: dict[str, Box], edges: list[tuple[str, str]]
) -> dict[tuple[str, str], list[Point]]:
    """A straight arrow for every edge, from the border of the parent to the border of the child."""
    routes = {}
    for parent, child in edges:
        parent_center = (
            (boxes[parent][0] + boxes[parent][2]) / 2,
            (boxes[parent][1] + boxes[parent][3]) / 2,
        )
        child_center = (
            (boxes[child][0] + boxes[child][2]) / 2,
            (boxes[child][1] + boxes[child][3]) / 2,
        )
        start = _edge_point(boxes[parent], child_center)
        end = _edge_point(boxes[child], parent_center)
        # The tip of the head is behind the end of the path, so the path ends a bit inside
        # the child box and the tip itself lands on the border
        length = ((end[0] - start[0]) ** 2 + (end[1] - start[1]) ** 2) ** 0.5
        end = (
            end[0] + (end[0] - start[0]) / length * ARROW_TIP_SETBACK,
            end[1] + (end[1] - start[1]) / length * ARROW_TIP_SETBACK,
        )
        routes[(parent, child)] = [start, end]
    return routes


def graph_layout(
    nodes: dict[str, str], edges: list[tuple[str, str]]
) -> tuple[dict[str, Box], dict[tuple[str, str], list[Point]]]:
    """The box of every node and the points of every arrow, as the picture draws them."""
    _, _, boxes = _draw_nodes(nodes, edges)
    return boxes, _routes(boxes, edges)


def draw(nodes: dict[str, str], edges: list[tuple[str, str]], path: Path) -> Figure:
    """Draw the nodes as boxes from left to right, with a straight arrow for every dependency."""
    figure, axes, boxes = _draw_nodes(nodes, edges)
    for start, end in _routes(boxes, edges).values():
        axes.add_patch(
            FancyArrowPatch(
                start,
                end,
                arrowstyle="-|>",
                mutation_scale=16,
                # No gap between the arrow and the boxes: it starts and ends where the route says
                shrinkA=0,
                shrinkB=0,
                color=EDGE_COLOR,
                linewidth=ARROW_LINEWIDTH,
                # Above the boxes, so every arrowhead is visible
                zorder=3,
            )
        )
    for text in axes.texts:
        text.set_zorder(2)
        text.get_bbox_patch().set_zorder(1)
    xs = [x for box in boxes.values() for x in (box[0], box[2])]
    ys = [y for box in boxes.values() for y in (box[1], box[3])]
    margin = 0.2
    axes.set_xlim(min(xs) - margin, max(xs) + margin)
    axes.set_ylim(min(ys) - margin, max(ys) + margin)
    # One data unit is one inch, so the boxes keep the size they were measured with
    figure.set_size_inches(max(xs) - min(xs) + 2 * margin, max(ys) - min(ys) + 2 * margin)
    path.parent.mkdir(parents=True, exist_ok=True)
    figure.savefig(path, format="png", dpi=100)
    return figure


if __name__ == "__main__":
    nodes, edges = load_graph()
    draw(nodes, edges, config.ASSET_GRAPH_PNG)
    print(f"Wrote {config.ASSET_GRAPH_PNG}")
