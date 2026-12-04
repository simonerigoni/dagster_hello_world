# Asset graph picture
#
# python -m dagster_hello_world.graph
"""Draw the asset graph with matplotlib, for the README. It looks like the graph of the Dagster UI."""

from pathlib import Path

from matplotlib.figure import Figure

from dagster_hello_world import config
from dagster_hello_world.definitions import defs

PARTITIONED_COLOR = "#a9d5f5"
OTHER_COLOR = "#d9d9d9"


def load_graph() -> tuple[dict[str, str], list[tuple[str, str]]]:
    """Return the assets, with a short description each, and the dependencies between them."""
    graph = defs.resolve_asset_graph()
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
    """Put each node one column to the right of its furthest parent."""
    column = {name: 0 for name in names}
    for _ in names:
        for parent, child in edges:
            column[child] = max(column[child], column[parent] + 1)
    return column


def draw(nodes: dict[str, str], edges: list[tuple[str, str]], path: Path) -> None:
    """Draw the nodes as boxes from left to right, with an arrow for every dependency."""
    column = assign_columns(list(nodes), edges)
    # Nodes in the same column are stacked in name order, so the picture stays stable
    next_row: dict[int, int] = {}
    position = {}
    for name in sorted(nodes, key=lambda item: (column[item], item)):
        row = next_row.get(column[name], 0)
        next_row[column[name]] = row + 1
        position[name] = (column[name], -row)

    figure = Figure(figsize=(11, 3.0))
    axes = figure.subplots()
    axes.axis("off")
    axes.set_xlim(-0.6, max(column.values()) + 0.6)
    # Extra room at the top and the bottom, so the curved arrows stay inside the picture
    axes.set_ylim(-max(next_row.values()) + 0.15, 1.0)
    boxes = {}
    for name, details in nodes.items():
        color = PARTITIONED_COLOR if "partitions" in details else OTHER_COLOR
        x, y = position[name]
        boxes[name] = axes.text(
            x,
            y,
            f"{name}\n{details}".strip(),
            ha="center",
            va="center",
            fontsize=11,
            bbox={"boxstyle": "round,pad=0.7", "facecolor": color, "edgecolor": "#555555"},
        )
    for parent, child in edges:
        # An arrow that skips a column curves over the boxes in between
        skips = column[child] - column[parent] > 1
        axes.annotate(
            "",
            xy=position[child],
            xytext=position[parent],
            arrowprops={
                "arrowstyle": "-|>",
                "color": "#555555",
                "patchA": boxes[parent].get_bbox_patch(),
                "patchB": boxes[child].get_bbox_patch(),
                "connectionstyle": "arc3,rad=-0.35" if skips else "arc3",
            },
        )
    path.parent.mkdir(parents=True, exist_ok=True)
    figure.savefig(path, format="png", dpi=100, bbox_inches="tight")


if __name__ == "__main__":
    nodes, edges = load_graph()
    draw(nodes, edges, config.ASSET_GRAPH_PNG)
    print(f"Wrote {config.ASSET_GRAPH_PNG}")
