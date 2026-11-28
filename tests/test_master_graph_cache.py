
# Tests for master-side graph partitioning and caching.

import unittest

from framework.master import Master
from algorithms.graph_generator import create_sample_graph
from framework.communication import (
    TASK_MAP_CACHED,
    RESULT_SUCCESS,
    RESULT_ERROR,
)


class TestMasterGraphCache(unittest.TestCase):

    def test_partition_sample_graph(self):
        master = Master(num_workers=4)
        graph = create_sample_graph()

        partitions = master.partition_graph(graph)

        self.assertEqual(
            partitions,
            {
                1: {"A": ["B", "C"]},
                2: {"B": ["C"]},
                3: {"C": ["A"]},
                4: {"D": []},
            },
        )

    def test_partition_more_nodes_than_workers(self):
        master = Master(num_workers=2)

        graph = {
            "A": ["B"],
            "B": ["C"],
            "C": ["D"],
            "D": ["A"],
        }

        partitions = master.partition_graph(graph)

        self.assertEqual(
            partitions,
            {
                1: {
                    "A": ["B"],
                    "C": ["D"],
                },
                2: {
                    "B": ["C"],
                    "D": ["A"],
                },
            },
        )

    def test_partition_more_workers_than_nodes(self):
        master = Master(num_workers=4)

        graph = {
            "A": ["B"],
            "B": ["A"],
        }

        partitions = master.partition_graph(graph)

        self.assertEqual(
            partitions[1],
            {"A": ["B"]},
        )
        self.assertEqual(
            partitions[2],
            {"B": ["A"]},
        )
        self.assertEqual(partitions[3], {})
        self.assertEqual(partitions[4], {})

    def test_initialize_graph_cache(self):
        master = Master(num_workers=4)

        try:
            master.start()

            result = master.initialize_graph_cache(
                create_sample_graph()
            )

            self.assertEqual(
                len(result["worker_results"]),
                4,
            )

            for worker_result in result["worker_results"]:
                self.assertEqual(
                    worker_result["status"],
                    RESULT_SUCCESS,
                )
        finally:
            master.shutdown()

    def test_cached_mapping_after_initialization(self):
        master = Master(num_workers=4)

        try:
            master.start()
            master.initialize_graph_cache(
                create_sample_graph()
            )

            task_id = master.submit(
                worker_id=1,
                task_type=TASK_MAP_CACHED,
                payload={
                    "operation": "pagerank",
                    "node": "A",
                    "rank": 0.25,
                },
            )

            result = master.collect([task_id])[0]

            self.assertEqual(
                result["status"],
                RESULT_SUCCESS,
            )
            self.assertEqual(
                result["value"],
                [("B", 0.125), ("C", 0.125)],
            )
        finally:
            master.shutdown()

    def test_clear_graph_cache(self):
        master = Master(num_workers=4)

        try:
            master.start()
            master.initialize_graph_cache(
                create_sample_graph()
            )

            results = master.clear_graph_cache()

            self.assertEqual(len(results), 4)

            for result in results:
                self.assertEqual(
                    result["status"],
                    RESULT_SUCCESS,
                )
                self.assertEqual(
                    result["value"]["cached_nodes"],
                    0,
                )
        finally:
            master.shutdown()

    def test_mapping_after_cache_clear_fails(self):
        master = Master(num_workers=4)

        try:
            master.start()
            master.initialize_graph_cache(
                create_sample_graph()
            )
            master.clear_graph_cache()

            task_id = master.submit(
                worker_id=1,
                task_type=TASK_MAP_CACHED,
                payload={
                    "operation": "pagerank",
                    "node": "A",
                    "rank": 0.25,
                },
            )

            result = master.collect([task_id])[0]

            self.assertEqual(
                result["status"],
                RESULT_ERROR,
            )
        finally:
            master.shutdown()

    def test_reinitialize_replaces_previous_graph(self):
        master = Master(num_workers=4)

        try:
            master.start()

            master.initialize_graph_cache({
                "A": ["B"],
                "B": ["A"],
            })

            master.initialize_graph_cache({
                "X": ["Y"],
                "Y": ["X"],
            })

            task_id = master.submit(
                worker_id=1,
                task_type=TASK_MAP_CACHED,
                payload={
                    "operation": "pagerank",
                    "node": "A",
                    "rank": 0.5,
                },
            )

            result = master.collect([task_id])[0]

            self.assertEqual(
                result["status"],
                RESULT_ERROR,
            )
        finally:
            master.shutdown()


if __name__ == "__main__":
    unittest.main()
