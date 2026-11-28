# This benchmark compares three implementations:
#- Baseline PageRank.
#- Iterative PageRank without graph caching.
#- Cached Iterative PageRank.
# It measures end-to-end execution time, including process startup and graph-cache initialization.


"""Benchmark baseline, iterative, and cached PageRank."""

import csv
import time
from pathlib import Path

from algorithms.graph_generator import generate_random_graph

from algorithms.pagerank import (
    run_baseline_pagerank,
    run_iterative_pagerank,
    run_cached_iterative_pagerank,
)


def measure(algorithm, graph, workers):
    start = time.perf_counter()

    result = algorithm(
        graph,
        num_workers=workers,
        tolerance=1e-6,
        max_iterations=30,
    )

    elapsed = time.perf_counter() - start

    return result, elapsed


def run_benchmarks():
    output_dir = Path("experiments/results")
    output_dir.mkdir(parents=True, exist_ok=True)

    output_file = output_dir / "cached_pagerank_benchmark.csv"

    algorithms = {
        "baseline": run_baseline_pagerank,
        "iterative": run_iterative_pagerank,
        "cached_iterative": run_cached_iterative_pagerank,
    }

    results = []

    for num_nodes in [10, 50, 100]:
        graph = generate_random_graph(
            num_nodes=num_nodes,
            edge_probability=0.05,
            seed=42,
        )

        for workers in [1, 2, 4]:
            run_results = {}

            for name, algorithm in algorithms.items():
                result, elapsed = measure(
                    algorithm,
                    graph,
                    workers,
                )

                run_results[name] = result

                row = {
                    "algorithm": name,
                    "nodes": num_nodes,
                    "workers": workers,
                    "time_seconds": elapsed,
                    "iterations": result["iterations"],
                    "converged": result["converged"],
                    "final_error": result["final_error"],
                    "rank_sum": sum(result["ranks"].values()),
                }

                results.append(row)

                print(
                    f"{name:18s} "
                    f"nodes={num_nodes:3d} "
                    f"workers={workers} "
                    f"time={elapsed:.4f}s "
                    f"iterations={result['iterations']}"
                )

            baseline_ranks = run_results["baseline"]["ranks"]

            for name, result in run_results.items():
                max_difference = max(
                    abs(
                        baseline_ranks[node]
                        - result["ranks"][node]
                    )
                    for node in graph
                )

                if max_difference > 1e-9:
                    raise AssertionError(
                        f"{name} differs from baseline: "
                        f"{max_difference}"
                    )

    with output_file.open("w", newline="") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "algorithm",
                "nodes",
                "workers",
                "time_seconds",
                "iterations",
                "converged",
                "final_error",
                "rank_sum",
            ],
        )

        writer.writeheader()
        writer.writerows(results)

    print(f"\nBenchmark results saved to {output_file}")

    return results


if __name__ == "__main__":
    run_benchmarks()
