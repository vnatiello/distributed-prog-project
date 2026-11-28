# Automated tests to Verify the graph generator 

# Tests for PageRank graph generation.

import unittest

from algorithms.graph_generator import (
    create_sample_graph,
    validate_graph,
    generate_random_graph,
)


class TestGraphGenerator(unittest.TestCase):

    def test_sample_graph(self):
        graph = create_sample_graph()

        self.assertEqual(len(graph), 4)
        self.assertEqual(graph["A"], ["B", "C"])
        self.assertEqual(graph["D"], [])

    def test_valid_graph(self):
        graph = create_sample_graph()
        self.assertTrue(validate_graph(graph))

    def test_invalid_destination(self):
        graph = {
            "A": ["B"],
            "B": ["C"],
        }

        with self.assertRaises(ValueError):
            validate_graph(graph)

    def test_random_graph_size(self):
        graph = generate_random_graph(10)

        self.assertEqual(len(graph), 10)

    def test_reproducible_graph(self):
        graph1 = generate_random_graph(10, seed=42)
        graph2 = generate_random_graph(10, seed=42)

        self.assertEqual(graph1, graph2)

    def test_zero_edge_probability(self):
        graph = generate_random_graph(
            5, edge_probability=0
        )

        self.assertTrue(
            all(len(neighbors) == 0 for neighbors in graph.values())
        )

    def test_invalid_node_count(self):
        with self.assertRaises(ValueError):
            generate_random_graph(0)


if __name__ == "__main__":
    unittest.main()
