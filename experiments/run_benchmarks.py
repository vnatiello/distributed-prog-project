# experiments/run_benchmarks.py
#
# Command-line runner for the PageRank and k-means benchmarks: sizes, worker counts, repeats, the edge
# probability (PageRank) or number of clusters (k-means), and where to save the results. The other settings use
# each benchmark's defaults, which are recorded in every row.

import argparse

from experiments import benchmark_kmeans, benchmark_pagerank

DEFAULT_SIZES = {
    "pagerank": [10, 50, 100],
    "kmeans": [10000, 100000],
}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="Benchmark the three PageRank or k-means implementations"
    )

    parser.add_argument(
        "--workload",
        choices=["pagerank", "kmeans"],
        default="pagerank",
        help="Algorithm to benchmark (default: pagerank)",
    )
    parser.add_argument(
        "--sizes",
        type=int,
        nargs="+",
        help="Graph sizes for PageRank or numbers of points for k-means (default: 10 50 100 or 10000 100000)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        nargs="+",
        default=[1, 2, 4],
        help="Worker counts (default: 1 2 4)",
    )
    parser.add_argument(
        "--repeats",
        type=int,
        default=2,
        help="Trials per configuration (default: 2)",
    )
    parser.add_argument(
        "--edge-probability",
        type=float,
        default=0.08,
        help="PageRank only (default: 0.08)",
    )
    parser.add_argument(
        "--clusters",
        type=int,
        default=16,
        help="k-means only (default: 16)",
    )
    parser.add_argument(
        "--output",
        default="experiments/results/step9",
        help="Directory for experiment results",
    )

    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    sizes = args.sizes or DEFAULT_SIZES[args.workload]

    if args.workload == "pagerank":
        records = benchmark_pagerank.run_benchmarks(
            sizes=sizes,
            workers=args.workers,
            repeats=args.repeats,
            edge_probability=args.edge_probability,
        )
        benchmark_pagerank.save_experiment_results(records, args.output)

    else:
        records = benchmark_kmeans.run_benchmarks(
            sizes=sizes,
            workers=args.workers,
            repeats=args.repeats,
            clusters=args.clusters,
        )
        benchmark_kmeans.save_experiment_results(records, args.output)


if __name__ == "__main__":
    main()
