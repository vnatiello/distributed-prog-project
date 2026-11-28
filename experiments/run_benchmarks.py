
# It supports a quick test and a larger experiment without modifying the benchmark engine.

"""Command-line runner for PageRank benchmarks."""

import argparse
import json
from pathlib import Path

from experiments.benchmark_pagerank import (
    environment_metadata,
    run_benchmarks,
    save_experiment_results,
    summarize_records,
)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="Benchmark four PageRank implementations"
    )

    parser.add_argument(
        "--sizes",
        type=int,
        nargs="+",
        default=[10, 50, 100],
        help="Graph sizes (default: 10 50 100)",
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
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
    )
    parser.add_argument(
        "--tolerance",
        type=float,
        default=1e-6,
    )
    parser.add_argument(
        "--max-iterations",
        type=int,
        default=100,
    )
    parser.add_argument(
        "--damping-factor",
        type=float,
        default=0.85,
    )
    parser.add_argument(
        "--output",
        default="experiments/results/step9",
        help="Directory for experiment results",
    )

    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)

    output_dir = Path(args.output)

    print("=" * 65)
    print("STEP 9: EXTENDED MAPREDUCE PERFORMANCE EXPERIMENTS")
    print("=" * 65)

    print(f"Graph sizes: {args.sizes}")
    print(f"Worker counts: {args.workers}")
    print(f"Repeats: {args.repeats}")
    print(f"Edge probability: {args.edge_probability}")
    print(f"Random seed: {args.seed}")

    records = run_benchmarks(
        sizes=args.sizes,
        workers=args.workers,
        repeats=args.repeats,
        edge_probability=args.edge_probability,
        seed=args.seed,
        damping_factor=args.damping_factor,
        tolerance=args.tolerance,
        max_iterations=args.max_iterations,
    )

    paths = save_experiment_results(
        records,
        output_dir,
    )

    metadata = environment_metadata()
    metadata["configuration"] = {
        "sizes": args.sizes,
        "workers": args.workers,
        "repeats": args.repeats,
        "edge_probability": args.edge_probability,
        "seed": args.seed,
        "damping_factor": args.damping_factor,
        "tolerance": args.tolerance,
        "max_iterations": args.max_iterations,
    }
    metadata["completed_runs"] = len(records)

    metadata_path = output_dir / "pagerank_environment.json"
    with metadata_path.open("w", encoding="utf-8") as file:
        json.dump(metadata, file, indent=2)

    print("\n" + "=" * 65)
    print("BENCHMARK SUMMARY")
    print("=" * 65)

    for row in summarize_records(records):
        print(
            f"{row['algorithm']:<18} "
            f"nodes={row['nodes']:<5} "
            f"workers={row['workers']} "
            f"mean={row['mean_seconds']:.6f}s "
            f"std={row['stdev_seconds']:.6f}s "
            f"converged={row['all_converged']}"
        )

    print("\nSaved files:")
    for path in paths.values():
        print(f"  {path}")
    print(f"  {metadata_path}")

    print("\nAll benchmark runs completed successfully.")


if __name__ == "__main__":
    main()
