# experiments/run_benchmarks.py
#
# Main function to run algorithm benchmarks

import argparse
import csv
import sys
from pathlib import Path

from experiments import benchmark_kmeans, benchmark_pagerank

DEFAULT_SIZES = {
    "pagerank": [10, 50, 100],
    "kmeans": [10000, 100000],
}

MATCHING_COLUMNS = [
    "mean_iterations",
    "messages_per_iteration",
    "bytes_per_iteration",
    "setup_messages",
    "setup_bytes",
]

TIMING_TOLERANCE = 0.3


def read_summary(directory, workload):
    path = Path(directory) / f"{workload}_summary.csv"

    with path.open(newline="", encoding="utf-8") as file:
        return list(csv.DictReader(file))


# Check the new summary against summaries from earlier runs. Iterations,
# messages and bytes don't depend on timing and should match exactly, but run
# times are only printed when the medians are more than 30% apart
def compare_results(workload, output_dir, compare_dirs):
    size_column = "nodes" if workload == "pagerank" else "points"
    new_rows = read_summary(output_dir, workload)
    problems = 0

    # First check that every configuration converged
    for row in new_rows:
        if (row["all_converged"] != "True"):
            print(f"Not converged: {row['algorithm']} {size_column}={row[size_column]} workers={row['workers']}")
            problems += 1

    # Next compare each row with the matching row from the earlier runs
    for compare_dir in compare_dirs:
        old_summary = read_summary(compare_dir, workload)
        old_rows = {(row["algorithm"], row[size_column], row["workers"]): row for row in old_summary}
        compared = 0

        for row in new_rows:
            key = (row["algorithm"], row[size_column], row["workers"])
            old_row = old_rows.get(key)

            if (old_row is None):
                continue

            label = f"{key[0]} {size_column}={key[1]} workers={key[2]}"
            compared += 1

            for column in MATCHING_COLUMNS:
                if (float(row[column]) != float(old_row[column])):
                    print(f"Mismatch: {label} {column} is {row[column]}, was {old_row[column]}")
                    problems += 1

            new_time = float(row["median_seconds"])
            old_time = float(old_row["median_seconds"])
            change = (new_time - old_time) / old_time

            if (abs(change) > TIMING_TOLERANCE):
                print(f"Timing: {label} median is {new_time:.3f}s, was {old_time:.3f}s ({change:+.0%})")

        print(f"Compared {compared} rows with {compare_dir}")

    # Last fail if anything didn't match
    if (problems > 0):
        sys.exit(f"{problems} problems found")


def main():
    parser = argparse.ArgumentParser(description="Runs benchmarking PageRank or k-means with MapReduce")

    parser.add_argument(
        "--workload",
        choices=["pagerank", "kmeans"],
        default="pagerank",
        help="Algorithm to benchmark",
    )
    parser.add_argument(
        "--sizes",
        type=int,
        nargs="+",
        help="Graph sizes for PageRank or numbers of points for k-means",
    )
    parser.add_argument(
        "--workers",
        type=int,
        nargs="+",
        default=[1, 2, 4],
        help="Worker counts",
    )
    parser.add_argument(
        "--repeats",
        type=int,
        default=2,
        help="Trials per configuration",
    )
    parser.add_argument(
        "--edge-probability",
        type=float,
        default=0.08,
        help="PageRank only",
    )
    parser.add_argument(
        "--clusters",
        type=int,
        default=16,
        help="k-means only",
    )
    parser.add_argument(
        "--output",
        default="experiments/results",
        help="Directory for experiment results",
    )
    parser.add_argument(
        "--compare",
        nargs="+",
        help="Earlier result directories to check the new results against",
    )

    args = parser.parse_args()
    sizes = args.sizes or DEFAULT_SIZES[args.workload]

    if (args.workload == "pagerank"):
        records = benchmark_pagerank.run_benchmarks(sizes, args.workers, args.repeats, args.edge_probability)
        benchmark_pagerank.save_experiment_results(records, args.output)

    else:
        records = benchmark_kmeans.run_benchmarks(sizes, args.workers, args.repeats, args.clusters)
        benchmark_kmeans.save_experiment_results(records, args.output)

    if (args.compare):
        compare_results(args.workload, args.output, args.compare)


if (__name__ == "__main__"):
    main()
