# This file verifies the full cached iterative implementation against our existing baseline.
import unittest

from algorithms.graph_generator import (
    create_sample_graph,
    generate_random_graph,
)

from algorithms.pagerank import (
    run_baseline_pagerank,
    run_cached_iterative_pagerank,
)


class TestCachedIterativePageRank(unittest.TestCase):

    def compare_results(self, graph, workers):
        baseline = run_baseline_pagerank(
            graph,
            num_workers=workers,
        )

        cached = run_cached_iterative_pagerank(
            graph,
            num_workers=workers,
        )

        self.assertEqual(
            baseline["converged"],
            cached["converged"],
        )

        self.assertEqual(
            baseline["iterations"],
            cached["iterations"],
        )

        self.assertEqual(
            len(baseline["convergence_history"]),
            len(cached["convergence_history"]),
        )

        for node in graph:
            self.assertAlmostEqual(
                baseline["ranks"][node],
                cached["ranks"][node],
                places=9,
            )

        for baseline_error, cached_error in zip(
            baseline["convergence_history"],
            cached["convergence_history"],
        ):
            self.assertAlmostEqual(
                baseline_error,
                cached_error,
                places=9,
            )

        self.assertAlmostEqual(
            sum(cached["ranks"].values()),
            1.0,
            places=9,
        )

    def test_sample_graph_four_workers(self):
        self.compare_results(
            create_sample_graph(),
            workers=4,
        )

    def test_sample_graph_one_worker(self):
        self.compare_results(
            create_sample_graph(),
            workers=1,
        )

    def test_random_graph(self):
        graph = generate_random_graph(
            num_nodes=10,
            edge_probability=0.3,
            seed=42,
        )

        self.compare_results(
            graph,
            workers=4,
        )

    def test_all_dangling_nodes(self):
        graph = {
            "A": [],
            "B": [],
            "C": [],
        }

        self.compare_results(
            graph,
            workers=4,
        )

    def test_single_node(self):
        self.compare_results(
            {"A": []},
            workers=2,
        )

    def test_max_iterations(self):
        graph = create_sample_graph()

        result = run_cached_iterative_pagerank(
            graph,
            max_iterations=2,
            tolerance=1e-15,
        )

        self.assertEqual(
            result["iterations"],
            2,
        )

        self.assertFalse(
            result["converged"],
        )

    def test_invalid_damping_factor(self):
        with self.assertRaises(ValueError):
            run_cached_iterative_pagerank(
                create_sample_graph(),
                damping_factor=1.5,
            )


if __name__ == "__main__":
    unittest.main()
