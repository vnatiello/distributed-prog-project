

# Integration tests for graph caching in a worker process.

import multiprocessing as mp
import unittest

from framework.worker import worker_main
from framework.communication import (
    TASK_CACHE_GRAPH,
    TASK_MAP_CACHED,
    TASK_CLEAR_CACHE,
    RESULT_SUCCESS,
    RESULT_ERROR,
    make_task,
)


class TestWorkerGraphCacheIntegration(unittest.TestCase):

    def setUp(self):
        context = mp.get_context("spawn")

        self.task_queue = context.Queue()
        self.result_queue = context.Queue()

        self.worker = context.Process(
            target=worker_main,
            args=(
                1,
                self.task_queue,
                self.result_queue,
            ),
        )

        self.worker.start()

    def tearDown(self):
        if self.worker.is_alive():
            self.worker.terminate()

        self.worker.join(timeout=5)

        self.task_queue.close()
        self.result_queue.close()

    def send_task(self, task_id, task_type, payload=None):
        task = make_task(
            task_id=task_id,
            task_type=task_type,
            payload=payload,
        )

        self.task_queue.put(task)

        result = self.result_queue.get(timeout=10)

        self.assertEqual(
            result["task_id"],
            task_id,
        )

        return result

    def test_cache_and_map(self):
        cache_result = self.send_task(
            1,
            TASK_CACHE_GRAPH,
            {
                "graph_partition": {
                    "A": ["B", "C"],
                }
            },
        )

        self.assertEqual(
            cache_result["status"],
            RESULT_SUCCESS,
        )

        self.assertEqual(
            cache_result["value"]["cached_nodes"],
            1,
        )

        map_result = self.send_task(
            2,
            TASK_MAP_CACHED,
            {
                "operation": "pagerank",
                "node": "A",
                "rank": 0.25,
            },
        )

        self.assertEqual(
            map_result["status"],
            RESULT_SUCCESS,
        )

        self.assertEqual(
            map_result["value"],
            [("B", 0.125), ("C", 0.125)],
        )

    def test_cache_persists_across_tasks(self):
        self.send_task(
            1,
            TASK_CACHE_GRAPH,
            {
                "graph_partition": {
                    "A": ["B", "C"],
                }
            },
        )

        first = self.send_task(
            2,
            TASK_MAP_CACHED,
            {
                "operation": "pagerank",
                "node": "A",
                "rank": 0.25,
            },
        )

        second = self.send_task(
            3,
            TASK_MAP_CACHED,
            {
                "operation": "pagerank",
                "node": "A",
                "rank": 0.5,
            },
        )

        self.assertEqual(
            first["value"],
            [("B", 0.125), ("C", 0.125)],
        )

        self.assertEqual(
            second["value"],
            [("B", 0.25), ("C", 0.25)],
        )

    def test_clear_cache(self):
        self.send_task(
            1,
            TASK_CACHE_GRAPH,
            {
                "graph_partition": {
                    "A": ["B"],
                }
            },
        )

        clear_result = self.send_task(
            2,
            TASK_CLEAR_CACHE,
        )

        self.assertEqual(
            clear_result["status"],
            RESULT_SUCCESS,
        )

        self.assertEqual(
            clear_result["value"]["cached_nodes"],
            0,
        )

        map_result = self.send_task(
            3,
            TASK_MAP_CACHED,
            {
                "operation": "pagerank",
                "node": "A",
                "rank": 0.25,
            },
        )

        self.assertEqual(
            map_result["status"],
            RESULT_ERROR,
        )


if __name__ == "__main__":
    unittest.main()
