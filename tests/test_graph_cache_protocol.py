# Add communication protocol tests - This verifies that the new task types work with the existing make_task() function.

"""Tests for graph-cache communication messages."""

import unittest

from framework.communication import (
    TASK_CACHE_GRAPH,
    TASK_MAP_CACHED,
    TASK_CLEAR_CACHE,
    make_task,
)


class TestGraphCacheProtocol(unittest.TestCase):

    def test_cache_graph_constant(self):
        self.assertEqual(
            TASK_CACHE_GRAPH,
            "CACHE_GRAPH",
        )

    def test_map_cached_constant(self):
        self.assertEqual(
            TASK_MAP_CACHED,
            "MAP_CACHED",
        )

    def test_clear_cache_constant(self):
        self.assertEqual(
            TASK_CLEAR_CACHE,
            "CLEAR_CACHE",
        )

    def test_create_cache_graph_task(self):
        payload = {
            "graph_partition": {
                "A": ["B", "C"],
            }
        }

        task = make_task(
            task_id=101,
            task_type=TASK_CACHE_GRAPH,
            payload=payload,
        )

        self.assertEqual(task["task_id"], 101)
        self.assertEqual(task["type"], TASK_CACHE_GRAPH)
        self.assertEqual(task["payload"], payload)

    def test_create_cached_map_task(self):
        payload = {
            "operation": "pagerank",
            "node": "A",
            "rank": 0.25,
        }

        task = make_task(
            task_id=102,
            task_type=TASK_MAP_CACHED,
            payload=payload,
        )

        self.assertEqual(task["type"], TASK_MAP_CACHED)
        self.assertEqual(task["payload"]["node"], "A")
        self.assertEqual(task["payload"]["rank"], 0.25)

    def test_create_clear_cache_task(self):
        task = make_task(
            task_id=103,
            task_type=TASK_CLEAR_CACHE,
            payload=None,
        )

        self.assertEqual(task["type"], TASK_CLEAR_CACHE)
        self.assertIsNone(task["payload"])


if __name__ == "__main__":
    unittest.main()
