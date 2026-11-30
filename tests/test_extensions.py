# tests/test_extensions.py
#
# Tests for the framework extensions: the iteration controller and the graph cache.

import unittest

from algorithms.graph_generator import generate_random_graph
from algorithms.pagerank import cached_pagerank_iteration, initialize_pagerank, pagerank_iteration, prepare_pagerank_records
from extensions.iterative_mapreduce import IterativeMapReduce
from framework.master import Master

def change(old, new):
    return abs(old - new)

class IterativeControllerTest(unittest.TestCase):
    def test_stops_at_first_iteration_below_tolerance(self):
        # Halving from 1.0, the change first drops below 1e-3 at iteration 10 (1/1024).
        controller = IterativeMapReduce(max_iterations=100, tolerance=1e-3)
        result = controller.run(1.0, lambda x: x / 2, change)

        self.assertTrue(result["converged"])
        self.assertEqual(result["iterations"], 10)

    def test_reports_nonconvergence_at_limit(self):
        # A computation that never settles must stop at the limit and report it didn't converge.
        controller = IterativeMapReduce(max_iterations=5, tolerance=1e-3)
        result = controller.run(0, lambda x: x + 1, change)

        self.assertFalse(result["converged"])
        self.assertEqual(result["iterations"], 5)
        self.assertEqual(result["state"], 5)

class GraphCacheTest(unittest.TestCase):
    def test_cache_stops_resending_the_graph(self):
        # The graph's links should be sent once, not every iteration.
        #
        # So after the one-time setup, each cached iteration should save at least as many
        # bytes as that setup sent.
        graph = generate_random_graph(200, edge_probability=8 / 199, seed=1)
        ranks = initialize_pagerank(graph)

        master = Master(num_workers=2, count_bytes=True)
        master.start()
        try:
            master.reset_stats()
            pagerank_iteration(master, prepare_pagerank_records(graph, ranks))
            uncached = master.stats["bytes_sent"]

            master.reset_stats()
            master.initialize_graph_cache(graph)
            setup = master.stats["bytes_sent"]

            master.reset_stats()
            cached_pagerank_iteration(master, graph, ranks)
            cached = master.stats["bytes_sent"]
        finally:
            master.shutdown()

        self.assertGreater(uncached - cached, 0.9 * setup)