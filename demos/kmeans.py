# demos/kmeans.py
#
# k-means with all three versions on a small and a large set of random points

import math
from pathlib import Path

from algorithms.kmeans import generate_points, run_baseline_kmeans, run_cached_iterative_kmeans, run_iterative_kmeans
from demos.common import CHART_STYLE, GRAY, INK, run_versions

SMALL_POINTS = 25
LARGE_POINTS = 5000
NUM_CLUSTERS = 5
CLUSTER_COLORS = ["#257de0", "#00b894", "#f2a600", "#008a17", "#ec4647"]
CLUSTER_SPREAD = 10.0
VERSIONS = {
    "Baseline": run_baseline_kmeans,
    "Iterative": run_iterative_kmeans,
    "Cached": run_cached_iterative_kmeans,
}


def main():
    # First run every version on a new small set of points and a new large one
    small_points = generate_points(SMALL_POINTS, NUM_CLUSTERS, CLUSTER_SPREAD, seed=None)
    large_points = generate_points(LARGE_POINTS, NUM_CLUSTERS, CLUSTER_SPREAD, seed=None)
    small_results = run_versions(VERSIONS, small_points, NUM_CLUSTERS)
    large_results = run_versions(VERSIONS, large_points, NUM_CLUSTERS)

    print(f"\nFinal centers on the {SMALL_POINTS} points:")

    for name, result in small_results.items():
        centers = ", ".join(f"({x:.1f}, {y:.1f})" for x, y in result["centroids"])
        print(f"{name:<10} {centers}")

    # Import matplotlib only after the runs
    import matplotlib.pyplot as plt

    plt.rcParams.update(CHART_STYLE)
    figure, axes = plt.subplots(2, 5, figsize=(20, 9), width_ratios=[1, 0.3, 1, 1, 1], layout="constrained")
    figure.get_layout_engine().set(w_pad=0.3, h_pad=0.3)

    rows = [
        (small_points, small_results, 40),
        (large_points, large_results, 2),
    ]

    # Next plot each input as plain points, then the same points colored by the
    # center they ended up closest to in each version
    for row, (points, results, size) in enumerate(rows):
        input_ax = axes[row][0]
        input_ax.scatter([x for x, _ in points], [y for _, y in points], s=size, color=GRAY)
        input_ax.set_title(f"{len(points):,} points")

        # Point an arrow from the input to its results
        arrow_ax = axes[row][1]
        arrow = {"arrowstyle": "-|>", "color": GRAY, "linewidth": 2, "mutation_scale": 25}
        arrow_ax.annotate("", xy=(1, 0.5), xytext=(0, 0.5), xycoords="axes fraction", arrowprops=arrow)
        arrow_ax.axis("off")

        for result_ax, (name, result) in zip(axes[row][2:], results.items()):
            result_ax.sharex(input_ax)
            result_ax.sharey(input_ax)
            centers = result["centroids"]
            clusters = [[] for _ in centers]

            for point in points:
                distances = [math.dist(point, center) for center in centers]
                clusters[distances.index(min(distances))].append(point)

            for cluster, color in zip(clusters, CLUSTER_COLORS):
                xs = [x for x, _ in cluster]
                ys = [y for _, y in cluster]
                result_ax.scatter(xs, ys, s=size, color=color)

            center_xs = [x for x, _ in centers]
            center_ys = [y for _, y in centers]
            result_ax.scatter(center_xs, center_ys, s=150, marker="X", color=INK, edgecolors="white")
            result_ax.set_title(f"{name} Result")

    figure.suptitle("k-means on MapReduce", fontsize=22)
    chart_path = Path(__file__).resolve().parent / "kmeans.png"
    figure.savefig(chart_path)

    print(f"\nChart saved to: {chart_path}")


if (__name__ == "__main__"):
    main()
