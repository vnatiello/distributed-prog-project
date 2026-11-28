
# This file tests the partition calculations, parameter validation, correctness against baseline PageRank, convergence, different worker counts, 
# and the number of All-Reduce rounds.

# These tests also check the mathematical correctness of the integrated algorithm 
# and ensure the two extensions work together through the existing multiprocessing framework.

import math
import unittest

from algorithms.graph_generator import (
    create_sample_graph,
)

from algorithms.pagerank import (
    run_cached_iterative_pagerank,
)

from algorithms.integrated_pagerank import (
    calculate_partition_dangling_mass,
    calculate_partition_convergence,
    calculate_partition_values,
    run_integrated_pagerank,
    validate_integrated_parameters,
)


class TestIntegratedPageRankHelpers(unittest.TestCase):

    def setUp(self):
        self.partition = {
            "A": ["B"],
            "B": [],
            "C": [],
        }

    def test_partition_dangling_mass(self):
        ranks = {
            "A": 0.2,
            "B": 0.3,
            "C": 0.5,
        }

        result = calculate_partition_dangling_mass(
            self.partition,
            ranks,
        )

        self.assertAlmostEqual(result, 0.8)

    def test_partition_without_dangling_nodes(self):
        partition = {
            "A": ["B"],
            "B": ["A"],
        }

        ranks = {
            "A": 0.4,
            "B": 0.6,
        }

        self.assertEqual(
            calculate_partition_dangling_mass(
                partition,
                ranks,
            ),
            0.0,
        )

    def test_partition_convergence(self):
        old_ranks = {
            "A": 0.2,
            "B": 0.3,
            "C": 0.5,
        }

        new_ranks = {
            "A": 0.3,
            "B": 0.4,
            "C": 0.3,
        }

        result = calculate_partition_convergence(
            self.partition,
            old_ranks,
            new_ranks,
        )

        self.assertAlmostEqual(result, 0.4)

    def test_empty_partition(self):
        self.assertEqual(
            calculate_partition_dangling_mass(
                {},
                {},
            ),
            0.0,
        )

        self.assertEqual(
            calculate_partition_convergence(
                {},
                {},
                {},
            ),
            0.0,
        )

    def test_partition_values_include_every_worker(self):
        partitions = {
            1: {"A": []},
            2: {"B": ["A"]},
            3: {},
        }

        ranks = {
            "A": 0.4,
            "B": 0.6,
        }

        result = calculate_partition_values(
            partitions,
            calculate_partition_dangling_mass,
            ranks,
        )

        self.assertEqual(set(result), {1, 2, 3})
        self.assertAlmostEqual(result[1], 0.4)
        self.assertEqual(result[2], 0.0)
        self.assertEqual(result[3], 0.0)


class TestIntegratedPageRankValidation(unittest.TestCase):

    def setUp(self):
        self.graph = create_sample_graph()

    def test_valid_parameters(self):
        validate_integrated_parameters(
            self.graph,
            4,
            0.85,
            1e-6,
            100,
        )

    def test_invalid_worker_count(self):
        with self.assertRaises(ValueError):
            run_integrated_pagerank(
                self.graph,
                num_workers=0,
            )

    def test_invalid_damping_factor(self):
        with self.assertRaises(ValueError):
            run_integrated_pagerank(
                self.graph,
                damping_factor=1.5,
            )

    def test_invalid_tolerance(self):
        with self.assertRaises(ValueError):
            run_integrated_pagerank(
                self.graph,
                tolerance=0,
            )

    def test_invalid_max_iterations(self):
        with self.assertRaises(ValueError):
            run_integrated_pagerank(
                self.graph,
                max_iterations=0,
            )

    def test_empty_graph(self):
        with self.assertRaises(ValueError):
            run_integrated_pagerank({})

    def test_nan_damping_factor(self):
        with self.assertRaises(ValueError):
            run_integrated_pagerank(
                self.graph,
                damping_factor=math.nan,
            )


class TestIntegratedPageRankExecution(unittest.TestCase):

    def test_sample_graph_converges(self):
        graph = create_sample_graph()

        result = run_integrated_pagerank(
            graph,
            num_workers=4,
            tolerance=1e-6,
            max_iterations=100,
        )

        self.assertTrue(result["converged"])

        self.assertLess(
            result["final_error"],
            1e-6,
        )

        self.assertAlmostEqual(
            sum(result["ranks"].values()),
            1.0,
            places=6,
        )

    def test_matches_cached_iterative_pagerank(self):
        graph = create_sample_graph()

        cached = run_cached_iterative_pagerank(
            graph,
            num_workers=4,
        )

        integrated = run_integrated_pagerank(
            graph,
            num_workers=4,
        )

        self.assertEqual(
            cached["converged"],
            integrated["converged"],
        )

        self.assertEqual(
            cached["iterations"],
            integrated["iterations"],
        )

        for node in graph:
            self.assertAlmostEqual(
                cached["ranks"][node],
                integrated["ranks"][node],
                places=6,
            )

    def test_two_allreduce_rounds_per_iteration(self):
        result = run_integrated_pagerank(
            create_sample_graph(),
            num_workers=4,
        )

        self.assertEqual(
            result["allreduce_rounds"],
            2 * result["iterations"],
        )

    def test_history_lengths(self):
        result = run_integrated_pagerank(
            create_sample_graph(),
            num_workers=4,
        )

        self.assertEqual(
            len(result["convergence_history"]),
            result["iterations"],
        )

        self.assertEqual(
            len(result["dangling_mass_history"]),
            result["iterations"],
        )

    def test_single_node_graph(self):
        result = run_integrated_pagerank(
            {"A": []},
            num_workers=4,
        )

        self.assertTrue(result["converged"])
        self.assertEqual(result["iterations"], 1)

        self.assertAlmostEqual(
            result["ranks"]["A"],
            1.0,
        )

    def test_all_dangling_graph(self):
        graph = {
            "A": [],
            "B": [],
            "C": [],
        }

        result = run_integrated_pagerank(
            graph,
            num_workers=4,
        )

        self.assertTrue(result["converged"])

        for node in graph:
            self.assertAlmostEqual(
                result["ranks"][node],
                1 / 3,
            )

    def test_max_iterations(self):
        result = run_integrated_pagerank(
            create_sample_graph(),
            num_workers=4,
            tolerance=1e-15,
            max_iterations=1,
        )

        self.assertEqual(result["iterations"], 1)
        self.assertFalse(result["converged"])
        self.assertEqual(
            result["allreduce_rounds"],
            2,
        )

    def test_different_worker_counts(self):
        graph = create_sample_graph()

        results = {}

        for count in (1, 2, 4):
            results[count] = run_integrated_pagerank(
                graph,
                num_workers=count,
            )

            self.assertTrue(
                results[count]["converged"]
            )

        reference = results[1]["ranks"]

        for count in (2, 4):
            for node in graph:
                self.assertAlmostEqual(
                    results[count]["ranks"][node],
                    reference[node],
                    places=6,
                )

    def test_zero_damping_factor(self):
        graph = create_sample_graph()

        result = run_integrated_pagerank(
            graph,
            damping_factor=0,
        )

        self.assertTrue(result["converged"])

        for node in graph:
            self.assertAlmostEqual(
                result["ranks"][node],
                1 / len(graph),
            )

    def test_returns_elapsed_time(self):
        result = run_integrated_pagerank(
            {"A": []},
            num_workers=1,
        )

        self.assertGreaterEqual(
            result["elapsed_time"],
            0,
        )


if __name__ == "__main__":
    unittest.main()
