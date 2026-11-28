#These tests verify that cached mapping produces the expected incoming contributions, 

# cached PageRank calculates the correct ranks, and the cached implementation matches the existing baseline.
import unittest

from framework.master import Master

from algorithms.graph_generator import (
    create_sample_graph,
)

from algorithms.pagerank import (
    initialize_pagerank,
    pagerank_iteration,
    cached_pagerank_iteration,
)


class TestCachedPageRank(unittest.TestCase):

    def setUp(self):
        self.graph = create_sample_graph()
        self.ranks = initialize_pagerank(self.graph)

        self.master = Master(num_workers=4)
        self.master.start()

    def tearDown(self):
        self.master.shutdown()

    def test_cached_mapreduce_contributions(self):
        self.master.initialize_graph_cache(self.graph)

        result = self.master.run_cached_mapreduce(
            graph=self.graph,
            ranks=self.ranks,
        )

        expected = {
            "A": 0.25,
            "B": 0.125,
            "C": 0.375,
        }

        self.assertEqual(result, expected)

    def test_cached_pagerank_first_iteration(self):
        self.master.initialize_graph_cache(self.graph)

        result = cached_pagerank_iteration(
            self.master,
            self.graph,
            self.ranks,
        )

        expected = {
            "A": 0.303125,
            "B": 0.196875,
            "C": 0.409375,
            "D": 0.090625,
        }

        for node in expected:
            self.assertAlmostEqual(
                result[node],
                expected[node],
                places=10,
            )

        self.assertAlmostEqual(
            sum(result.values()),
            1.0,
            places=10,
        )

    def test_cached_matches_baseline(self):
        self.master.initialize_graph_cache(self.graph)

        baseline_result = pagerank_iteration(
            self.master,
            self.graph,
            self.ranks,
        )

        cached_result = cached_pagerank_iteration(
            self.master,
            self.graph,
            self.ranks,
        )

        for node in self.graph:
            self.assertAlmostEqual(
                baseline_result[node],
                cached_result[node],
                places=10,
            )


if __name__ == "__main__":
    unittest.main()
