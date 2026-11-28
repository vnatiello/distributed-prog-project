import contextlib
import io
import unittest

from algorithms.integrated_pagerank import run_integrated_pagerank
from algorithms.pagerank import run_baseline_pagerank, run_cached_iterative_pagerank, run_iterative_pagerank

VARIANTS = {
    "baseline": run_baseline_pagerank,
    "iterative": run_iterative_pagerank,
    "cached": run_cached_iterative_pagerank,
    "integrated": run_integrated_pagerank,
}

# A cycle (A -> B -> C -> A), a dangling node (D) and a node nothing links to (E).
GRAPH = {"A": ["B"], "B": ["C"], "C": ["A", "D"], "D": [], "E": ["A"]}

def reference_pagerank(graph, damping=0.85, iterations=500):
    """Sequential power iteration, written without any framework code."""
    n = len(graph)
    ranks = {node: 1 / n for node in graph}
    for _ in range(iterations):
        dangling = sum(ranks[node] for node, out in graph.items() if not out)
        new = {node: (1 - damping) / n + damping * dangling / n for node in graph}
        for node, out in graph.items():
            for target in out:
                new[target] += damping * ranks[node] / len(out)
        ranks = new
    return ranks

def run_quietly(variant, graph, workers):
    with contextlib.redirect_stdout(io.StringIO()):
        return variant(graph, num_workers=workers, tolerance=1e-10, max_iterations=500)

class PageRankTest(unittest.TestCase):
    def test_variants_match_reference(self):
        """Every variant, at any worker count, must agree with a sequential implementation."""
        expected = reference_pagerank(GRAPH)

        for name, variant in VARIANTS.items():
            for workers in (1, 4):
                with self.subTest(variant=name, workers=workers):
                    result = run_quietly(variant, GRAPH, workers)
                    self.assertTrue(result["converged"])
                    for node, rank in expected.items():
                        self.assertAlmostEqual(result["ranks"][node], rank, delta=1e-8)

    def test_hand_solved_graph(self):
        """A known answer that doesn't depend on the reference implementation above.

        A links to B and C, which both link back to A. Solving the PageRank
        equations by hand with d = 0.85 gives A = 18/37 and B = C = 19/74.
        """
        graph = {"A": ["B", "C"], "B": ["A"], "C": ["A"]}
        expected = {"A": 18 / 37, "B": 19 / 74, "C": 19 / 74}

        for name, variant in VARIANTS.items():
            with self.subTest(variant=name):
                ranks = run_quietly(variant, graph, workers=2)["ranks"]
                for node, rank in expected.items():
                    self.assertAlmostEqual(ranks[node], rank, delta=1e-8)