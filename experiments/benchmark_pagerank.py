# complete benchmark engine, CSV exports, and summaries.

#This engine measures each algorithm end to end and checks numerical correctness against baseline PageRank before accepting the result.

#The output will include three CSV files: raw trial measurements, aggregated summaries, and speedups relative to baseline.


"""Reproducible PageRank performance experiments."""

import csv
import math
import platform
import random
import statistics
import sys
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

from algorithms.graph_generator import generate_random_graph
from algorithms.pagerank import (
    run_baseline_pagerank,
    run_iterative_pagerank,
    run_cached_iterative_pagerank,
)
from algorithms.integrated_pagerank import run_integrated_pagerank


ALGORITHMS = {
    "baseline": run_baseline_pagerank,
    "iterative": run_iterative_pagerank,
    "cached_iterative": run_cached_iterative_pagerank,
    "integrated": run_integrated_pagerank,
}

RAW_FIELDS = [
    "algorithm", "nodes", "edges", "workers", "trial",
    "elapsed_seconds", "iterations", "converged",
    "final_error", "rank_sum", "max_rank_difference",
    "allreduce_rounds", "seed", "edge_probability",
    "damping_factor", "tolerance", "max_iterations",
]

SUMMARY_FIELDS = [
    "algorithm", "nodes", "edges", "workers", "trials",
    "mean_seconds", "median_seconds", "stdev_seconds",
    "min_seconds", "max_seconds", "mean_iterations",
    "all_converged", "max_rank_difference",
    "mean_allreduce_rounds",
]

SPEEDUP_FIELDS = [
    "nodes", "workers", "algorithm",
    "baseline_mean_seconds", "algorithm_mean_seconds",
    "speedup_vs_baseline",
]


def validate_config(
    sizes, workers, repeats, edge_probability,
    seed, damping_factor, tolerance, max_iterations,
):
    if not sizes or any(
        type(n) is not int or n < 1 for n in sizes
    ):
        raise ValueError("sizes must contain positive integers")

    if not workers or any(
        type(n) is not int or n < 1 for n in workers
    ):
        raise ValueError("workers must contain positive integers")

    if type(repeats) is not int or repeats < 1:
        raise ValueError("repeats must be positive")

    if type(seed) is not int:
        raise ValueError("seed must be an integer")

    if not (
        isinstance(edge_probability, (int, float))
        and not isinstance(edge_probability, bool)
        and math.isfinite(edge_probability)
        and 0 <= edge_probability <= 1
    ):
        raise ValueError("Invalid edge probability")

    if not (
        isinstance(damping_factor, (int, float))
        and not isinstance(damping_factor, bool)
        and math.isfinite(damping_factor)
        and 0 <= damping_factor <= 1
    ):
        raise ValueError("Invalid damping factor")

    if not (
        isinstance(tolerance, (int, float))
        and not isinstance(tolerance, bool)
        and math.isfinite(tolerance)
        and tolerance > 0
    ):
        raise ValueError("Invalid tolerance")

    if type(max_iterations) is not int or max_iterations < 1:
        raise ValueError("Invalid max_iterations")


def count_edges(graph):
    return sum(len(neighbors) for neighbors in graph.values())


def maximum_rank_difference(reference, candidate):
    if set(reference) != set(candidate):
        raise ValueError("PageRank node sets do not match")

    return max(
        abs(reference[node] - candidate[node])
        for node in reference
    )


def validate_result(result, graph):
    required = {
        "ranks", "iterations", "converged", "final_error"
    }
    if not isinstance(result, dict) or not required.issubset(result):
        raise ValueError("Algorithm returned an invalid result")

    ranks = result["ranks"]
    if set(ranks) != set(graph):
        raise ValueError("Result has incorrect graph nodes")

    if any(
        not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value < 0
        for value in ranks.values()
    ):
        raise ValueError("Invalid PageRank score")

    rank_sum = sum(ranks.values())
    if not math.isclose(rank_sum, 1.0, abs_tol=1e-6):
        raise ValueError(
            f"PageRank mass was not conserved: {rank_sum}"
        )

    if (
        type(result["iterations"]) is not int
        or result["iterations"] < 1
    ):
        raise ValueError("Invalid iteration count")

    if not isinstance(result["converged"], bool):
        raise ValueError("Invalid convergence status")

    error = result["final_error"]
    if (
        not isinstance(error, (int, float))
        or not math.isfinite(error)
        or error < 0
    ):
        raise ValueError("Invalid final convergence error")


def execute_algorithm(
    algorithm, graph, num_workers,
    damping_factor=0.85, tolerance=1e-6,
    max_iterations=100,
):
    if algorithm not in ALGORITHMS:
        raise ValueError(f"Unknown algorithm: {algorithm}")

    runner = ALGORITHMS[algorithm]

    # Measure the same end-to-end scope for all variants:
    # worker startup, graph setup, iterations, and shutdown.
    start = perf_counter()
    result = runner(
        graph,
        num_workers=num_workers,
        damping_factor=damping_factor,
        tolerance=tolerance,
        max_iterations=max_iterations,
    )
    elapsed = perf_counter() - start

    validate_result(result, graph)
    return result, elapsed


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
    # Run matched experiments across all four variants.

    sizes = tuple(sizes)
    workers = tuple(workers)

    validate_config(
        sizes, workers, repeats, edge_probability,
        seed, damping_factor, tolerance, max_iterations,
    )

    records = []
    total = len(sizes) * len(workers) * repeats * len(ALGORITHMS)
    completed = 0

    # Shuffle the variants' run order each trial.
    order_rng = random.Random(seed)

    for nodes in sizes:
        # Fixed graph for every algorithm, worker count,
        # and trial at a given graph size.
        graph = generate_random_graph(
            num_nodes=nodes,
            edge_probability=edge_probability,
            seed=seed + nodes,
        )
        edges = count_edges(graph)

        for worker_count in workers:
            for trial in range(1, repeats + 1):
                # Run the variants in a random order so that no
                # variant is always first, then check each one
                # against the baseline for this configuration.
                run_order = list(ALGORITHMS)
                order_rng.shuffle(run_order)

                outcomes = {}
                for algorithm in run_order:
                    outcomes[algorithm] = execute_algorithm(
                        algorithm=algorithm,
                        graph=graph,
                        num_workers=worker_count,
                        damping_factor=damping_factor,
                        tolerance=tolerance,
                        max_iterations=max_iterations,
                    )

                reference_ranks = outcomes["baseline"][0]["ranks"]
                reference_converged = outcomes["baseline"][0]["converged"]

                for algorithm in ALGORITHMS:
                    result, elapsed = outcomes[algorithm]

                    if algorithm == "baseline":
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
                        "final_error": result["final_error"],
                        "rank_sum": sum(result["ranks"].values()),
                        "max_rank_difference": difference,
                        "allreduce_rounds": result.get(
                            "allreduce_rounds", 0
                        ),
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
            "mean_seconds": statistics.mean(times),
            "median_seconds": statistics.median(times),
            "stdev_seconds": (
                statistics.stdev(times) if len(times) > 1 else 0.0
            ),
            "min_seconds": min(times),
            "max_seconds": max(times),
            "mean_iterations": statistics.mean(iterations),
            "all_converged": all(row["converged"] for row in group),
            "max_rank_difference": max(
                row["max_rank_difference"] for row in group
            ),
            "mean_allreduce_rounds": statistics.mean(
                row["allreduce_rounds"] for row in group
            ),
        })

    return summary


def calculate_speedups(summary):
    baseline_times = {
        (row["nodes"], row["workers"]): row["mean_seconds"]
        for row in summary
        if row["algorithm"] == "baseline"
    }

    speedups = []
    for row in summary:
        key = (row["nodes"], row["workers"])
        if key not in baseline_times:
            raise ValueError("Missing baseline for speedup calculation")

        baseline_time = baseline_times[key]
        algorithm_time = row["mean_seconds"]

        speedups.append({
            "nodes": row["nodes"],
            "workers": row["workers"],
            "algorithm": row["algorithm"],
            "baseline_mean_seconds": baseline_time,
            "algorithm_mean_seconds": algorithm_time,
            "speedup_vs_baseline": (
                baseline_time / algorithm_time
                if algorithm_time > 0 else math.nan
            ),
        })

    return speedups


def write_csv(path, records, fieldnames):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)

    return path


def save_experiment_results(records, output_dir):
    output_dir = Path(output_dir)
    summary = summarize_records(records)
    speedups = calculate_speedups(summary)

    paths = {
        "raw": write_csv(
            output_dir / "pagerank_raw.csv",
            records,
            RAW_FIELDS,
        ),
        "summary": write_csv(
            output_dir / "pagerank_summary.csv",
            summary,
            SUMMARY_FIELDS,
        ),
        "speedups": write_csv(
            output_dir / "pagerank_speedups.csv",
            speedups,
            SPEEDUP_FIELDS,
        ),
    }

    return paths

def environment_metadata():
    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "python": sys.version.split()[0],
        "platform": platform.platform(),
        "processor": platform.processor(),
        "cpu_count": __import__("os").cpu_count(),
        "architecture": "Single-machine Python multiprocessing",
        "timing_scope": "End-to-end wall-clock time",
        "timing_clock": "time.perf_counter",
        "measurement_note": (
            "Worker startup, graph setup, iteration execution, "
            "and shutdown are included."
        ),
    }
