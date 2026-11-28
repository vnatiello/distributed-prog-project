
"""Tests for worker-local graph caching."""

import unittest

from framework.graph_cache import WorkerGraphCache


class TestWorkerGraphCache(unittest.TestCase):

    def setUp(self):
        self.cache = WorkerGraphCache()

    def test_cache_starts_empty(self):
        self.assertEqual(self.cache.size(), 0)

    def test_load_graph_partition(self):
        count = self.cache.load({
            "A": ["B", "C"],
            "B": ["C"],
        })

        self.assertEqual(count, 2)
        self.assertEqual(self.cache.size(), 2)

    def test_cached_pagerank_mapping(self):
        self.cache.load({
            "A": ["B", "C"],
        })

        result = self.cache.map_cached(
            operation="pagerank",
            node="A",
            rank=0.25,
        )

        self.assertEqual(
            result,
            [("B", 0.125), ("C", 0.125)],
        )

    def test_cached_dangling_node(self):
        self.cache.load({
            "D": [],
        })

        result = self.cache.map_cached(
            operation="pagerank",
            node="D",
            rank=0.25,
        )

        self.assertEqual(result, [])

    def test_missing_cached_node(self):
        self.cache.load({
            "A": ["B"],
        })

        with self.assertRaises(KeyError):
            self.cache.map_cached(
                operation="pagerank",
                node="B",
                rank=0.25,
            )

    def test_unsupported_cached_operation(self):
        self.cache.load({
            "A": ["B"],
        })

        with self.assertRaises(ValueError):
            self.cache.map_cached(
                operation="word_count",
                node="A",
                rank=0.25,
            )

    def test_clear_cache(self):
        self.cache.load({
            "A": ["B"],
            "B": [],
        })

        self.cache.clear()

        self.assertEqual(self.cache.size(), 0)

    def test_loading_replaces_previous_cache(self):
        self.cache.load({
            "A": ["B"],
        })

        self.cache.load({
            "C": ["D"],
        })

        self.assertEqual(self.cache.size(), 1)
        self.assertNotIn("A", self.cache.graph)
        self.assertIn("C", self.cache.graph)

    def test_invalid_partition(self):
        with self.assertRaises(ValueError):
            self.cache.load(["A", "B"])

    def test_invalid_adjacency_list(self):
        with self.assertRaises(ValueError):
            self.cache.load({
                "A": "B",
            })

    def test_load_copies_adjacency_lists(self):
        neighbors = ["B"]

        self.cache.load({
            "A": neighbors,
        })

        neighbors.append("C")

        self.assertEqual(
            self.cache.graph["A"],
            ["B"],
        )

    def test_invalid_load_preserves_existing_cache(self):
        self.cache.load({
            "A": ["B"],
        })

        with self.assertRaises(ValueError):
            self.cache.load({
                "C": ["D"],
                "E": "F",
            })

        self.assertEqual(
            self.cache.graph,
            {"A": ["B"]},
        )


if __name__ == "__main__":
    unittest.main()
