# experiments/run_benchmarks.py
#
# Main function to run algorithm benchmarks

import argparse

from experiments import benchmark_kmeans, benchmark_pagerank

DEFAULT_SIZES = {
    "pagerank": [10, 50, 100],
    "kmeans": [10000, 100000],
}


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

    args = parser.parse_args()
    sizes = args.sizes or DEFAULT_SIZES[args.workload]

    if (args.workload == "pagerank"):
        records = benchmark_pagerank.run_benchmarks(sizes, args.workers, args.repeats, args.edge_probability)
        benchmark_pagerank.save_experiment_results(records, args.output)

    else:
        records = benchmark_kmeans.run_benchmarks(sizes, args.workers, args.repeats, args.clusters)
        benchmark_kmeans.save_experiment_results(records, args.output)


if (__name__ == "__main__"):
    main()
