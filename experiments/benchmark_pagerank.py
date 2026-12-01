# experiments/benchmark_pagerank.py
#
# Runs every PageRank variant on the same graphs, checks each one against the baseline, and records the run
# times, iterations, and messages and bytes through the master in two CSV files: one row per run, and a summary.

import csv
import statistics
from pathlib import Path
from time import perf_counter

from algorithms.graph_generator import generate_random_graph
from algorithms.pagerank import (
    run_baseline_pagerank,
    run_iterative_pagerank,
    run_cached_iterative_pagerank,
)

ALGORITHMS = {
    "baseline": run_baseline_pagerank,
    "iterative": run_iterative_pagerank,
    "cached_iterative": run_cached_iterative_pagerank,
}

RAW_FIELDS = [
    "algorithm", "nodes", "edges", "workers", "trial",
    "elapsed_seconds", "iterations", "converged",
    "max_rank_difference",
    "messages_per_iteration", "bytes_per_iteration",
    "setup_messages", "setup_bytes",
    "seed", "edge_probability",
    "damping_factor", "tolerance", "max_iterations",
]

SUMMARY_FIELDS = [
    "algorithm", "nodes", "edges", "workers", "trials",
    "median_seconds", "min_seconds", "max_seconds", "mean_iterations",
    "all_converged", "max_rank_difference",
    "messages_per_iteration", "bytes_per_iteration",
    "setup_messages", "setup_bytes",
]


def count_edges(graph):
    return sum(len(neighbors) for neighbors in graph.values())


def maximum_rank_difference(reference, candidate):
    return max(
        abs(reference[node] - candidate[node])
        for node in reference
    )


def execute_algorithm(
    algorithm, graph, num_workers,
    damping_factor=0.85, tolerance=1e-6,
    max_iterations=100, count_bytes=False,
):
    runner = ALGORITHMS[algorithm]

    start = perf_counter()
    result = runner(
        graph,
        num_workers=num_workers,
        damping_factor=damping_factor,
        tolerance=tolerance,
        max_iterations=max_iterations,
        count_bytes=count_bytes,
    )
    elapsed = perf_counter() - start

    return result, elapsed


def calculate_message_complexity(result):
    # Average messages and bytes per iteration, plus the one-time cache setup (zero for variants without one).

    iteration_stats = result["iteration_stats"]
    setup_stats = result.get("setup_stats", {})

    return {
        "messages_per_iteration": statistics.mean(
            stats["messages_sent"] + stats["messages_received"] for stats in iteration_stats
        ),
        "bytes_per_iteration": statistics.mean(
            stats["bytes_sent"] + stats["bytes_received"] for stats in iteration_stats
        ),
        "setup_messages": setup_stats.get("messages_sent", 0) + setup_stats.get("messages_received", 0),
        "setup_bytes": setup_stats.get("bytes_sent", 0) + setup_stats.get("bytes_received", 0),
    }


def run_benchmarks(
    sizes=(10, 50, 100),
    workers=(1, 2, 4),
    repeats=2,
    edge_probability=0.08,
    seed=42,
    damping_factor=0.85,
    tolerance=1e-6,
    max_iterations=100,
    verbose=True,
):
    records = []
    total = len(sizes) * len(workers) * repeats * len(ALGORITHMS)
    completed = 0

    for nodes in sizes:
        # First generate a random graph to use for the benchmark
        graph = generate_random_graph(
            num_nodes=nodes,
            edge_probability=edge_probability,
            seed=seed + nodes,
        )
        edges = count_edges(graph)

        for worker_count in workers:
            # Next do one run to measure the message complexity of each algorithm variant
            message_complexities = {}

            for algorithm in ALGORITHMS:
                result, _ = execute_algorithm(
                    algorithm=algorithm,
                    graph=graph,
                    num_workers=worker_count,
                    damping_factor=damping_factor,
                    tolerance=tolerance,
                    max_iterations=max_iterations,
                    count_bytes=True,
                )
                message_complexities[algorithm] = calculate_message_complexity(result)

            # Last do timing runs without message complexity tracking
            for trial in range(1, repeats + 1):
                reference_ranks = None
                reference_converged = None

                for algorithm in ALGORITHMS:
                    result, elapsed = execute_algorithm(
                        algorithm=algorithm,
                        graph=graph,
                        num_workers=worker_count,
                        damping_factor=damping_factor,
                        tolerance=tolerance,
                        max_iterations=max_iterations,
                    )

                    if algorithm == "baseline":
                        reference_ranks = result["ranks"]
                        reference_converged = result["converged"]
                        difference = 0.0
                    else:
                        difference = maximum_rank_difference(
                            reference_ranks, result["ranks"]
                        )
                        if difference > 1e-5:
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
                        "nodes": nodes,
                        "edges": edges,
                        "workers": worker_count,
                        "trial": trial,
                        "elapsed_seconds": elapsed,
                        "iterations": result["iterations"],
                        "converged": result["converged"],
                        "max_rank_difference": difference,
                        "messages_per_iteration": message_complexities[algorithm]["messages_per_iteration"],
                        "bytes_per_iteration": message_complexities[algorithm]["bytes_per_iteration"],
                        "setup_messages": message_complexities[algorithm]["setup_messages"],
                        "setup_bytes": message_complexities[algorithm]["setup_bytes"],
                        "seed": seed + nodes,
                        "edge_probability": edge_probability,
                        "damping_factor": damping_factor,
                        "tolerance": tolerance,
                        "max_iterations": max_iterations,
                    }
                    records.append(record)
                    completed += 1

                    if verbose:
                        print(
                            f"[{completed}/{total}] "
                            f"{algorithm:<17} "
                            f"nodes={nodes:<5} "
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
            record["nodes"],
            record["workers"],
        )
        groups.setdefault(key, []).append(record)

    summary = []

    for key, group in sorted(groups.items()):
        times = [row["elapsed_seconds"] for row in group]
        iterations = [row["iterations"] for row in group]

        summary.append({
            "algorithm": key[0],
            "nodes": key[1],
            "edges": group[0]["edges"],
            "workers": key[2],
            "trials": len(group),
            "median_seconds": statistics.median(times),
            "min_seconds": min(times),
            "max_seconds": max(times),
            "mean_iterations": statistics.mean(iterations),
            "all_converged": all(row["converged"] for row in group),
            "max_rank_difference": max(
                row["max_rank_difference"] for row in group
            ),
            "messages_per_iteration": group[0]["messages_per_iteration"],
            "bytes_per_iteration": group[0]["bytes_per_iteration"],
            "setup_messages": group[0]["setup_messages"],
            "setup_bytes": group[0]["setup_bytes"],
        })

    return summary


def write_csv(path, records, fieldnames):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)


def save_experiment_results(records, output_dir):
    output_dir = Path(output_dir)

    write_csv(output_dir / "pagerank_raw.csv", records, RAW_FIELDS)
    write_csv(output_dir / "pagerank_summary.csv", summarize_records(records), SUMMARY_FIELDS)
