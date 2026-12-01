# experiments/benchmark_kmeans.py
#
# Runs every k-means variant on the same points, checks each one against the baseline, and records the run
# times, iterations, and messages and bytes through the master in two CSV files: one row per run, and a summary.

import math
import statistics
from pathlib import Path
from time import perf_counter

from algorithms.kmeans import (
    generate_points,
    run_baseline_kmeans,
    run_cached_iterative_kmeans,
    run_iterative_kmeans,
)
from experiments.benchmark_pagerank import calculate_message_complexity, write_csv

ALGORITHMS = {
    "baseline": run_baseline_kmeans,
    "iterative": run_iterative_kmeans,
    "cached_iterative": run_cached_iterative_kmeans,
}

RAW_FIELDS = [
    "algorithm", "points", "clusters", "workers", "trial",
    "elapsed_seconds", "iterations", "converged",
    "max_center_difference",
    "messages_per_iteration", "bytes_per_iteration",
    "setup_messages", "setup_bytes",
    "seed", "tolerance", "max_iterations",
]

SUMMARY_FIELDS = [
    "algorithm", "points", "clusters", "workers", "trials",
    "median_seconds", "min_seconds", "max_seconds", "mean_iterations",
    "all_converged", "max_center_difference",
    "messages_per_iteration", "bytes_per_iteration",
    "setup_messages", "setup_bytes",
]


def maximum_center_difference(reference, candidate):
    return max(
        math.dist(reference_center, candidate_center)
        for reference_center, candidate_center in zip(reference, candidate)
    )


def execute_algorithm(
    algorithm, points, clusters, num_workers,
    tolerance=1e-6, max_iterations=100, count_bytes=False,
):
    runner = ALGORITHMS[algorithm]

    start = perf_counter()
    result = runner(
        points,
        clusters,
        num_workers=num_workers,
        tolerance=tolerance,
        max_iterations=max_iterations,
        count_bytes=count_bytes,
    )
    elapsed = perf_counter() - start

    return result, elapsed


def run_benchmarks(
    sizes=(10000, 100000),
    workers=(1, 2, 4),
    repeats=2,
    clusters=16,
    seed=42,
    tolerance=1e-6,
    max_iterations=100,
    verbose=True,
):
    records = []
    total = len(sizes) * len(workers) * repeats * len(ALGORITHMS)
    completed = 0

    for num_points in sizes:
        # First generate random points to use for the benchmark
        points = generate_points(num_points, clusters, seed=seed + num_points)

        for worker_count in workers:
            # Next do one run to measure the message complexity of each algorithm variant
            message_complexities = {}

            for algorithm in ALGORITHMS:
                result, _ = execute_algorithm(
                    algorithm=algorithm,
                    points=points,
                    clusters=clusters,
                    num_workers=worker_count,
                    tolerance=tolerance,
                    max_iterations=max_iterations,
                    count_bytes=True,
                )
                message_complexities[algorithm] = calculate_message_complexity(result)

            # Last do timing runs without message complexity tracking
            for trial in range(1, repeats + 1):
                reference_centers = None
                reference_converged = None

                for algorithm in ALGORITHMS:
                    result, elapsed = execute_algorithm(
                        algorithm=algorithm,
                        points=points,
                        clusters=clusters,
                        num_workers=worker_count,
                        tolerance=tolerance,
                        max_iterations=max_iterations,
                    )

                    if algorithm == "baseline":
                        reference_centers = result["centroids"]
                        reference_converged = result["converged"]
                        difference = 0.0
                    else:
                        difference = maximum_center_difference(
                            reference_centers, result["centroids"]
                        )
                        if difference > 1e-6:
                            raise AssertionError(
                                f"{algorithm} disagrees with baseline: "
                                f"max difference={difference}"
                            )
                        if result["converged"] != reference_converged:
                            raise AssertionError(
                                f"{algorithm} convergence status differs"
                            )

                    record = {
                        "algorithm": algorithm,
                        "points": num_points,
                        "clusters": clusters,
                        "workers": worker_count,
                        "trial": trial,
                        "elapsed_seconds": elapsed,
                        "iterations": result["iterations"],
                        "converged": result["converged"],
                        "max_center_difference": difference,
                        "messages_per_iteration": message_complexities[algorithm]["messages_per_iteration"],
                        "bytes_per_iteration": message_complexities[algorithm]["bytes_per_iteration"],
                        "setup_messages": message_complexities[algorithm]["setup_messages"],
                        "setup_bytes": message_complexities[algorithm]["setup_bytes"],
                        "seed": seed + num_points,
                        "tolerance": tolerance,
                        "max_iterations": max_iterations,
                    }
                    records.append(record)
                    completed += 1

                    if verbose:
                        print(
                            f"[{completed}/{total}] "
                            f"{algorithm:<17} "
                            f"points={num_points:<7} "
                            f"workers={worker_count} "
                            f"trial={trial} "
                            f"time={elapsed:.5f}s "
                            f"iterations={result['iterations']} "
                            f"converged={result['converged']}",
                            flush=True,
                        )

    return records


def summarize_records(records):
    groups = {}

    for record in records:
        key = (
            record["algorithm"],
            record["points"],
            record["workers"],
        )
        groups.setdefault(key, []).append(record)

    summary = []

    for key, group in sorted(groups.items()):
        times = [row["elapsed_seconds"] for row in group]
        iterations = [row["iterations"] for row in group]

        summary.append({
            "algorithm": key[0],
            "points": key[1],
            "clusters": group[0]["clusters"],
            "workers": key[2],
            "trials": len(group),
            "median_seconds": statistics.median(times),
            "min_seconds": min(times),
            "max_seconds": max(times),
            "mean_iterations": statistics.mean(iterations),
            "all_converged": all(row["converged"] for row in group),
            "max_center_difference": max(
                row["max_center_difference"] for row in group
            ),
            "messages_per_iteration": group[0]["messages_per_iteration"],
            "bytes_per_iteration": group[0]["bytes_per_iteration"],
            "setup_messages": group[0]["setup_messages"],
            "setup_bytes": group[0]["setup_bytes"],
        })

    return summary


def save_experiment_results(records, output_dir):
    output_dir = Path(output_dir)

    write_csv(output_dir / "kmeans_raw.csv", records, RAW_FIELDS)
    write_csv(output_dir / "kmeans_summary.csv", summarize_records(records), SUMMARY_FIELDS)
