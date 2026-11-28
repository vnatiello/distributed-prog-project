

# Test suite for the PageRank benchmarking utilities.

import csv
import tempfile
import unittest
from pathlib import Path

from experiments.benchmark_pagerank import (
    ALGORITHMS,
    RAW_FIELDS,
    count_edges,
    maximum_rank_difference,
    validate_config,
    validate_result,
    summarize_records,
    calculate_speedups,
    write_csv,
    save_experiment_results,
    run_benchmarks,
)


class TestBenchmarkHelpers(unittest.TestCase):

    def test_four_algorithms_registered(self):
        self.assertEqual(
            set(ALGORITHMS),
            {
                "baseline",
                "iterative",
                "cached_iterative",
                "integrated",
            },
        )

    def test_count_edges(self):
        graph = {
            "A": ["B", "C"],
            "B": ["C"],
            "C": [],
        }
        self.assertEqual(count_edges(graph), 3)

    def test_rank_difference(self):
        reference = {"A": 0.4, "B": 0.6}
        candidate = {"A": 0.5, "B": 0.5}
        self.assertAlmostEqual(
            maximum_rank_difference(reference, candidate),
            0.1,
        )

    def test_mismatched_rank_nodes(self):
        with self.assertRaises(ValueError):
            maximum_rank_difference(
                {"A": 1.0},
                {"B": 1.0},
            )

    def test_valid_configuration(self):
        validate_config(
            [10, 50], [1, 2], 2, 0.08,
            42, 0.85, 1e-6, 100,
        )

    def test_invalid_graph_size(self):
        with self.assertRaises(ValueError):
            validate_config(
                [0], [1], 1, 0.08,
                42, 0.85, 1e-6, 100,
            )

    def test_invalid_repeats(self):
        with self.assertRaises(ValueError):
            validate_config(
                [10], [1], 0, 0.08,
                42, 0.85, 1e-6, 100,
            )

    def test_invalid_edge_probability(self):
        with self.assertRaises(ValueError):
            validate_config(
                [10], [1], 1, 1.5,
                42, 0.85, 1e-6, 100,
            )

    def test_valid_pagerank_result(self):
        validate_result(
            {
                "ranks": {"A": 0.4, "B": 0.6},
                "iterations": 5,
                "converged": True,
                "final_error": 1e-7,
            },
            {"A": ["B"], "B": ["A"]},
        )

    def test_invalid_rank_sum(self):
        with self.assertRaises(ValueError):
            validate_result(
                {
                    "ranks": {"A": 0.2, "B": 0.3},
                    "iterations": 5,
                    "converged": True,
                    "final_error": 1e-7,
                },
                {"A": ["B"], "B": ["A"]},
            )


class TestBenchmarkSummary(unittest.TestCase):

    def setUp(self):
        self.records = [
            {
                "algorithm": "baseline",
                "nodes": 10, "edges": 15,
                "workers": 2, "trial": 1,
                "elapsed_seconds": 0.2,
                "iterations": 10, "converged": True,
                "max_rank_difference": 0.0,
                "allreduce_rounds": 0,
            },
            {
                "algorithm": "baseline",
                "nodes": 10, "edges": 15,
                "workers": 2, "trial": 2,
                "elapsed_seconds": 0.4,
                "iterations": 10, "converged": True,
                "max_rank_difference": 0.0,
                "allreduce_rounds": 0,
            },
            {
                "algorithm": "integrated",
                "nodes": 10, "edges": 15,
                "workers": 2, "trial": 1,
                "elapsed_seconds": 0.15,
                "iterations": 10, "converged": True,
                "max_rank_difference": 1e-12,
                "allreduce_rounds": 20,
            },
        ]

    def test_mean_runtime(self):
        summary = summarize_records(self.records)
        baseline = next(
            row for row in summary
            if row["algorithm"] == "baseline"
        )
        self.assertAlmostEqual(
            baseline["mean_seconds"], 0.3
        )

    def test_trial_count(self):
        summary = summarize_records(self.records)
        baseline = next(
            row for row in summary
            if row["algorithm"] == "baseline"
        )
        self.assertEqual(baseline["trials"], 2)

    def test_single_trial_std_is_zero(self):
        summary = summarize_records(self.records)
        integrated = next(
            row for row in summary
            if row["algorithm"] == "integrated"
        )
        self.assertEqual(
            integrated["stdev_seconds"], 0.0
        )

    def test_speedup(self):
        summary = summarize_records(self.records)
        speedups = calculate_speedups(summary)
        integrated = next(
            row for row in speedups
            if row["algorithm"] == "integrated"
        )
        self.assertAlmostEqual(
            integrated["speedup_vs_baseline"], 2.0
        )

    def test_missing_baseline(self):
        summary = summarize_records(
            [self.records[-1]]
        )
        with self.assertRaises(ValueError):
            calculate_speedups(summary)

    def test_csv_export(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "test.csv"
            write_csv(
                path,
                [{"algorithm": "baseline"}],
                ["algorithm"],
            )
            with path.open(newline="") as file:
                rows = list(csv.DictReader(file))
            self.assertEqual(
                rows[0]["algorithm"], "baseline"
            )

    def test_save_all_csv_files(self):
        # Fill missing raw fields for this export test.
        records = []
        for record in self.records:
            full = {field: "" for field in RAW_FIELDS}
            full.update(record)
            records.append(full)

        with tempfile.TemporaryDirectory() as directory:
            paths = save_experiment_results(
                records, directory
            )
            self.assertEqual(len(paths), 3)
            self.assertTrue(
                all(path.exists() for path in paths.values())
            )


class TestBenchmarkIntegration(unittest.TestCase):

    def test_small_complete_benchmark(self):
        # Four real multiprocessing runs.
        records = run_benchmarks(
            sizes=(4,),
            workers=(1,),
            repeats=1,
            edge_probability=0.25,
            seed=42,
            verbose=False,
        )

        self.assertEqual(len(records), 4)
        self.assertEqual(
            {r["algorithm"] for r in records},
            set(ALGORITHMS),
        )
        self.assertTrue(
            all(r["converged"] for r in records)
        )

        integrated = next(
            r for r in records
            if r["algorithm"] == "integrated"
        )
        self.assertEqual(
            integrated["allreduce_rounds"],
            2 * integrated["iterations"],
        )


if __name__ == "__main__":
    unittest.main()
