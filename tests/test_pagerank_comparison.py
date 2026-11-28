
# Tests comparing baseline and iterative PageRank.

import unittest

from algorithms.graph_generator import (
    create_sample_graph,
    generate_random_graph,
)
from experiments.compare_pagerank import compare_pagerank


class TestPageRankComparison(unittest.TestCase):

    def assert_comparison_passes(self, graph, **kwargs):
        result = compare_pagerank(
            graph=graph,
            **kwargs,
        )

        self.assertTrue(
            result["passed"],
            msg=f"Comparison failed: {result}",
        )

    def test_sample_graph(self):
        self.assert_comparison_passes(
            create_sample_graph()
        )

    def test_directed_cycle(self):
        graph = {
            "A": ["B"],
            "B": ["C"],
            "C": ["A"],
        }

        self.assert_comparison_passes(graph)

    def test_star_graph(self):
        graph = {
            "A": ["B", "C", "D", "E"],
            "B": [],
            "C": [],
            "D": [],
            "E": [],
        }

        self.assert_comparison_passes(graph)

    def test_all_dangling_graph(self):
        graph = {
            "A": [],
            "B": [],
            "C": [],
            "D": [],
        }

        self.assert_comparison_passes(graph)

    def test_single_node_graph(self):
        self.assert_comparison_passes(
            {"A": []}
        )

    def test_random_graph(self):
        graph = generate_random_graph(
            num_nodes=20,
            edge_probability=0.2,
            seed=42,
        )

        self.assert_comparison_passes(graph)

    def test_different_worker_counts(self):
        graph = create_sample_graph()

        for workers in (1, 2, 4):
            with self.subTest(workers=workers):
                self.assert_comparison_passes(
                    graph,
                    num_workers=workers,
                )

    def test_max_iteration_limit(self):
        graph = create_sample_graph()

        result = compare_pagerank(
            graph=graph,
            max_iterations=1,
            tolerance=1e-15,
        )

        self.assertTrue(result["passed"])
        self.assertFalse(result["baseline"]["converged"])
        self.assertFalse(result["extended"]["converged"])
        self.assertEqual(result["baseline"]["iterations"], 1)
        self.assertEqual(result["extended"]["iterations"], 1)


if __name__ == "__main__":
    unittest.main()
