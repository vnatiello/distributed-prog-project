# tests/test_extensions.py
#
# Tests for the framework extensions: the iteration controller, All-Reduce, and the graph cache.

import unittest

from algorithms.graph_generator import generate_random_graph
from algorithms.pagerank import cached_pagerank_iteration, initialize_pagerank, pagerank_iteration
from extensions.iterative_mapreduce import IterativeMapReduce
from framework.master import Master

class IterativeControllerTest(unittest.TestCase):
    def test_stops_at_first_iteration_below_tolerance(self):
        # Halving each time, the change first drops below 1e-3 at iteration 10 (1/1024).
        controller = IterativeMapReduce(max_iterations=100, tolerance=1e-3)
        change = 1.0
        while (controller.should_continue()):
            change /= 2
            controller.record(change)

        result = controller.summary()
        self.assertTrue(result["converged"])
        self.assertEqual(result["iterations"], 10)

    def test_reports_nonconvergence_at_limit(self):
        # A computation that never settles must stop at the limit and report it didn't converge.
        controller = IterativeMapReduce(max_iterations=5, tolerance=1e-3)
        while (controller.should_continue()):
            controller.record(1.0)

        result = controller.summary()
        self.assertFalse(result["converged"])
        self.assertEqual(result["iterations"], 5)

class AllReduceTest(unittest.TestCase):
    def test_every_worker_holds_the_global_result(self):
        # All-Reduce means every worker ends up holding the same, correct aggregate.
        values = [1.5, -2.0, 4.0]
        expected = {"sum": 3.5, "min": -2.0, "max": 4.0, "mean": 3.5 / 3}

        master = Master(num_workers=len(values))
        master.start()
        try:
            for (operation, value) in expected.items():
                with self.subTest(operation=operation):
                    result = master.run_all_reduce(values, operation)
                    self.assertAlmostEqual(result["result"], value)

                    for (worker) in master.get_allreduce_results():
                        self.assertAlmostEqual(worker["value"]["global_result"], value)
        finally:
            master.shutdown()

class GraphCacheTest(unittest.TestCase):
    def test_cache_stops_resending_the_graph(self):
        # The graph's links should be sent once, not every iteration.
        #
        # So after the one-time setup, each cached iteration should save about as many
        # bytes as that setup sent.
        graph = generate_random_graph(200, edge_probability=8 / 199, seed=1)
        ranks = initialize_pagerank(graph)

        master = Master(num_workers=2, count_bytes=True)
        master.start()
        try:
            master.reset_stats()
            pagerank_iteration(master, graph, ranks)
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