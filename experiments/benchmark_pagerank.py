# experiments/benchmark_pagerank.py
#
# Run all three PageRank versions on the same graphs. The run times, iterations
# and message counts and sizes get saved to two CSV files, one with every run
# and one with a summary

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


def execute_algorithm(algorithm, graph, num_workers, count_bytes=False):
    runner = ALGORITHMS[algorithm]
    start = perf_counter()
    result = runner(graph, num_workers, count_bytes=count_bytes)
    elapsed = perf_counter() - start

    return result, elapsed


def calculate_message_complexity(result):

    iteration_stats = result["iteration_stats"]
    setup_stats = result.get("setup_stats", {})
    iteration_messages = []
    iteration_bytes = []

    for stats in iteration_stats:
        iteration_messages.append(stats["messages_sent"] + stats["messages_received"])
        iteration_bytes.append(stats["bytes_sent"] + stats["bytes_received"])

    messages_per_iteration = statistics.mean(iteration_messages)
    bytes_per_iteration = statistics.mean(iteration_bytes)
    setup_messages = setup_stats.get("messages_sent", 0) + setup_stats.get("messages_received", 0)
    setup_bytes = setup_stats.get("bytes_sent", 0) + setup_stats.get("bytes_received", 0)

    return {
        "messages_per_iteration": messages_per_iteration,
        "bytes_per_iteration": bytes_per_iteration,
        "setup_messages": setup_messages,
        "setup_bytes": setup_bytes,
    }


def run_benchmarks(sizes, workers, repeats, edge_probability):
    records = []

    for nodes in sizes:
        # First generate a random graph to use for the benchmark
        graph = generate_random_graph(nodes, edge_probability, 42 + nodes)
        edges = sum(len(neighbors) for neighbors in graph.values())

        for worker_count in workers:
            # Next do one run to measure the message complexity of each algorithm variant
            message_complexities = {}

            for algorithm in ALGORITHMS:
                result, _ = execute_algorithm(algorithm, graph, worker_count, count_bytes=True)
                message_complexities[algorithm] = calculate_message_complexity(result)

            # Now do timing runs without message complexity tracking
            for trial in range(1, repeats + 1):
                for algorithm in ALGORITHMS:
                    result, elapsed = execute_algorithm(algorithm, graph, worker_count)

                    record = {
                        "algorithm": algorithm,
                        "nodes": nodes,
                        "edges": edges,
                        "workers": worker_count,
                        "trial": trial,
                        "elapsed_seconds": elapsed,
                        "iterations": result["iterations"],
                        "converged": result["converged"],
                        "messages_per_iteration": message_complexities[algorithm]["messages_per_iteration"],
                        "bytes_per_iteration": message_complexities[algorithm]["bytes_per_iteration"],
                        "setup_messages": message_complexities[algorithm]["setup_messages"],
                        "setup_bytes": message_complexities[algorithm]["setup_bytes"],
                    }
                    records.append(record)

                    print(f"{algorithm} nodes={nodes} workers={worker_count} trial={trial} time={elapsed:.3f}s")

    return records


def write_csv(path, records):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, records[0].keys())
        writer.writeheader()
        writer.writerows(records)


def save_experiment_results(records, output_dir):
    output_dir = Path(output_dir)
    groups = {}
    summary = []

    for record in records:
        key = (record["algorithm"], record["nodes"], record["workers"])
        groups.setdefault(key, []).append(record)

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
            "messages_per_iteration": group[0]["messages_per_iteration"],
            "bytes_per_iteration": group[0]["bytes_per_iteration"],
            "setup_messages": group[0]["setup_messages"],
            "setup_bytes": group[0]["setup_bytes"],
        })

    write_csv(output_dir / "pagerank_raw.csv", records)
    write_csv(output_dir / "pagerank_summary.csv", summary)
