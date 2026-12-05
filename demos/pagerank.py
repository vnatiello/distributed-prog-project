# demos/pagerank.py
#
# PageRank with all three versions on a small and a larger random graph. Each
# result sizes the nodes by their final rank and gives each of the top five its own color

import math
import random
from pathlib import Path

from algorithms.graph_generator import generate_random_graph
from algorithms.pagerank import run_baseline_pagerank, run_cached_iterative_pagerank, run_iterative_pagerank
from demos.common import CHART_STYLE, GRAY, INK, run_versions

SMALL_NODES = 10
LARGE_NODES = 25
LARGE_EDGE_PROBABILITY = 0.08
RANK_COLORS = ["#257de0", "#00b894", "#f2a600", "#008a17", "#ec4647"]

VERSIONS = {
    "Baseline": run_baseline_pagerank,
    "Iterative": run_iterative_pagerank,
    "Cached": run_cached_iterative_pagerank,
}


def main():
    small_graph = generate_random_graph(SMALL_NODES, seed=None)
    large_graph = generate_random_graph(LARGE_NODES, LARGE_EDGE_PROBABILITY, seed=None)
    small_results = run_versions(VERSIONS, small_graph)
    large_results = run_versions(VERSIONS, large_graph)

    print(f"\nFinal ranks on the {SMALL_NODES}-node graph:")
    print(f"{'Node':<6}" + "".join(f"{name:>11}" for name in small_results))

    for node in small_graph:
        print(f"{node:<6}" + "".join(f"{result['ranks'][node]:11.4f}" for result in small_results.values()))

    # Import matplotlib only after the runs
    import matplotlib.pyplot as plt

    plt.rcParams.update(CHART_STYLE)
    figure, axes = plt.subplots(2, 5, figsize=(20, 10), width_ratios=[1, 0.3, 1, 1, 1], layout="constrained")
    figure.get_layout_engine().set(w_pad=0.3, h_pad=0.3)

    # Each row holds a graph, its results, the size of an input node and how far
    # apart the nodes have to be
    rows = [
        (small_graph, small_results, 500, 0.25),
        (large_graph, large_results, 300, 0.16),
    ]

    for row, (graph, results, node_size, min_distance) in enumerate(rows):
        # Place the nodes at random spots, far enough apart that their circles
        # don't overlap
        positions = {}

        for node in graph:
            while (True):
                position = (random.random(), random.random())

                if (all(math.dist(position, other) >= min_distance for other in positions.values())):
                    break

            positions[node] = position

        # Point an arrow from the input to its results
        arrow_ax = axes[row][1]
        arrow = {"arrowstyle": "-|>", "color": GRAY, "linewidth": 2, "mutation_scale": 25}
        arrow_ax.annotate("", xy=(1, 0.5), xytext=(0, 0.5), xycoords="axes fraction", arrowprops=arrow)
        arrow_ax.axis("off")

        # The input gives every node the same size. Each result sizes the nodes in
        # proportion to their final rank, with the highest rank at four times the input
        # size, and fills the top nodes with one color per place
        drawings = [(axes[row][0], {node: node_size for node in graph}, {}, f"{len(graph)} nodes")]

        for ax, (name, result) in zip(axes[row][2:], results.items()):
            largest_rank = max(result["ranks"].values())
            sizes = {node: 4 * node_size * rank / largest_rank for node, rank in result["ranks"].items()}
            ranked_nodes = sorted(result["ranks"], key=result["ranks"].get, reverse=True)
            fills = dict(zip(ranked_nodes, RANK_COLORS))
            drawings.append((ax, sizes, fills, f"{name} Result"))

        for ax, sizes, fills, title in drawings:
            for node, neighbors in graph.items():
                for neighbor in neighbors:
                    # Stop each arrow at the edge of the circles it connects. A
                    # marker's size is its area, so its radius is half the square root
                    arrow = {
                        "arrowstyle": "-|>",
                        "color": GRAY,
                        "shrinkA": math.sqrt(sizes[node]) / 2,
                        "shrinkB": math.sqrt(sizes[neighbor]) / 2 + 2,
                    }
                    ax.annotate("", xy=positions[neighbor], xytext=positions[node], arrowprops=arrow)

            for node, (x, y) in positions.items():
                fill = fills.get(node, "white")
                ax.scatter(x, y, s=sizes[node], color=fill, edgecolors=INK, linewidths=1.5, zorder=3)

            ax.set_title(title)
            ax.set_aspect("equal")
            ax.margins(0.15)
            ax.axis("off")

    figure.suptitle("PageRank on MapReduce", fontsize=22)
    chart_path = Path(__file__).resolve().parent / "pagerank.png"
    figure.savefig(chart_path)

    print(f"\nChart saved to: {chart_path}")


if (__name__ == "__main__"):
    main()
