# tests/test_pagerank.py
#
# Check every PageRank version against ranks calculated without the framework

import contextlib
import io
import unittest

from algorithms.pagerank import run_baseline_pagerank, run_cached_iterative_pagerank, run_iterative_pagerank

VARIANTS = {
    "baseline": run_baseline_pagerank,
    "iterative": run_iterative_pagerank,
    "cached": run_cached_iterative_pagerank,
}

# A -> B -> C -> A is a cycle, D has no outgoing links and nothing links to E
GRAPH = {"A": ["B"], "B": ["C"], "C": ["A", "D"], "D": [], "E": ["A"]}


class PageRankTest(unittest.TestCase):
    def test_variants_match_reference(self):
        # Every version should match a sequential implementation no matter how many
        # workers there are

        # Sequential power iteration that doesn't use any framework code
        damping = 0.85
        n = len(GRAPH)
        ranks = {node: 1 / n for node in GRAPH}

        for _ in range(500):
            dangling = sum(ranks[node] for node, out in GRAPH.items() if (not out))
            new = {node: (1 - damping) / n + damping * dangling / n for node in GRAPH}

            for node, out in GRAPH.items():
                for target in out:
                    new[target] += damping * ranks[node] / len(out)
            ranks = new

        expected = ranks

        for name, variant in VARIANTS.items():
            for workers in (1, 4):
                with self.subTest(variant=name, workers=workers):
                    with contextlib.redirect_stdout(io.StringIO()):
                        result = variant(GRAPH, num_workers=workers, tolerance=1e-10, max_iterations=500)

                    self.assertTrue(result["converged"])
                    for node, rank in expected.items():
                        self.assertAlmostEqual(result["ranks"][node], rank, delta=1e-8)
