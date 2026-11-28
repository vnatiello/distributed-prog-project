# Test PageRank initialization and the Mapper

# Tests for PageRank initialization and mapping.

import unittest

from algorithms.graph_generator import create_sample_graph
from algorithms.pagerank import initialize_pagerank
from baseline.mapper import execute_map

from baseline.reducer import execute_reduce

from algorithms.pagerank import (
    calculate_dangling_rank,
    update_pagerank,
)

from framework.master import Master

from algorithms.pagerank import (
    prepare_pagerank_records,
    pagerank_iteration,
)

from algorithms.pagerank import (
    calculate_convergence,
    run_baseline_pagerank,
)

from algorithms.pagerank import run_iterative_pagerank

class TestPageRankInitialization(unittest.TestCase):

    def test_initialize_four_nodes(self):
        graph = create_sample_graph()

        ranks = initialize_pagerank(graph)

        self.assertEqual(
            ranks,
            {
                "A": 0.25,
                "B": 0.25,
                "C": 0.25,
                "D": 0.25,
            },
        )

    def test_initial_ranks_sum_to_one(self):
        graph = create_sample_graph()

        ranks = initialize_pagerank(graph)

        self.assertAlmostEqual(
            sum(ranks.values()),
            1.0,
        )

    def test_single_node_graph(self):
        graph = {"A": []}

        ranks = initialize_pagerank(graph)

        self.assertEqual(ranks, {"A": 1.0})

    def test_empty_graph_rejected(self):
        with self.assertRaises(ValueError):
            initialize_pagerank({})


class TestPageRankMapper(unittest.TestCase):

    def test_node_with_two_outgoing_links(self):
        record = ("A", ["B", "C"], 0.25)

        result = execute_map("pagerank", record)

        self.assertEqual(
            result,
            [
                ("B", 0.125),
                ("C", 0.125),
            ],
        )

    def test_node_with_one_outgoing_link(self):
        record = ("B", ["C"], 0.25)

        result = execute_map("pagerank", record)

        self.assertEqual(
            result,
            [("C", 0.25)],
        )

    def test_dangling_node(self):
        record = ("D", [], 0.25)

        result = execute_map("pagerank", record)

        self.assertEqual(result, [])

    def test_contributions_sum_to_node_rank(self):
        record = ("A", ["B", "C", "D"], 0.30)

        result = execute_map("pagerank", record)

        total = sum(value for _, value in result)

        self.assertAlmostEqual(total, 0.30)


class TestPageRankReducer(unittest.TestCase):

    def test_reducer_single_contribution(self):
        result = execute_reduce(
            "pagerank", "A", [0.25]
        )

        self.assertEqual(result, ("A", 0.25))

    def test_reducer_multiple_contributions(self):
        result = execute_reduce(
            "pagerank", "C", [0.125, 0.25]
        )

        self.assertEqual(result, ("C", 0.375))

    def test_reducer_empty_contributions(self):
        result = execute_reduce(
            "pagerank", "D", []
        )

        self.assertEqual(result, ("D", 0))

    def test_calculate_dangling_rank(self):
        graph = create_sample_graph()
        ranks = initialize_pagerank(graph)

        dangling_rank = calculate_dangling_rank(
            graph, ranks
        )

        self.assertAlmostEqual(dangling_rank, 0.25)

    def test_multiple_dangling_nodes(self):
        graph = {
            "A": ["B"],
            "B": [],
            "C": [],
        }

        ranks = {
            "A": 0.4,
            "B": 0.3,
            "C": 0.3,
        }

        self.assertAlmostEqual(
            calculate_dangling_rank(graph, ranks),
            0.6,
        )

    def test_first_pagerank_update(self):
        graph = create_sample_graph()

        incoming = {
            "A": 0.25,
            "B": 0.125,
            "C": 0.375,
        }

        new_ranks = update_pagerank(
            graph,
            incoming,
            dangling_rank=0.25,
            damping_factor=0.85,
        )

        expected = {
            "A": 0.303125,
            "B": 0.196875,
            "C": 0.409375,
            "D": 0.090625,
        }

        for node in graph:
            self.assertAlmostEqual(
                new_ranks[node],
                expected[node],
            )

    def test_updated_ranks_sum_to_one(self):
        graph = create_sample_graph()

        incoming = {
            "A": 0.25,
            "B": 0.125,
            "C": 0.375,
        }

        new_ranks = update_pagerank(
            graph,
            incoming,
            dangling_rank=0.25,
        )

        self.assertAlmostEqual(
            sum(new_ranks.values()),
            1.0,
        )

    def test_invalid_damping_factor(self):
        graph = create_sample_graph()

        with self.assertRaises(ValueError):
            update_pagerank(
                graph,
                {},
                dangling_rank=0.25,
                damping_factor=1.5,
            )



class TestPageRankIntegration(unittest.TestCase):

    def setUp(self):
        self.graph = create_sample_graph()
        self.ranks = initialize_pagerank(self.graph)

        self.master = Master(num_workers=4)
        self.master.start()

    def tearDown(self):
        self.master.shutdown()

    def test_prepare_pagerank_records(self):
        records = prepare_pagerank_records(
            self.graph,
            self.ranks,
        )

        expected = [
            ("A", ["B", "C"], 0.25),
            ("B", ["C"], 0.25),
            ("C", ["A"], 0.25),
            ("D", [], 0.25),
        ]

        self.assertEqual(records, expected)

    def test_prepare_records_invalid_ranks(self):
        invalid_ranks = {
            "A": 0.5,
            "B": 0.5,
        }

        with self.assertRaises(ValueError):
            prepare_pagerank_records(
                self.graph,
                invalid_ranks,
            )

    def test_mapreduce_pagerank_contributions(self):
        records = prepare_pagerank_records(
            self.graph,
            self.ranks,
        )

        result = self.master.run_mapreduce(
            input_data=records,
            map_operation="pagerank",
            reduce_operation="pagerank",
        )

        expected = {
            "A": 0.25,
            "B": 0.125,
            "C": 0.375,
        }

        self.assertEqual(set(result), set(expected))

        for node in expected:
            self.assertAlmostEqual(
                result[node],
                expected[node],
            )

    def test_complete_pagerank_iteration(self):
        result = pagerank_iteration(
            master=self.master,
            graph=self.graph,
            ranks=self.ranks,
            damping_factor=0.85,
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
            )

    def test_rank_conservation(self):
        result = pagerank_iteration(
            master=self.master,
            graph=self.graph,
            ranks=self.ranks,
        )

        self.assertAlmostEqual(
            sum(result.values()),
            1.0,
        )

    def test_four_worker_processes(self):
        pids = [
            process.pid
            for process in self.master.workers
        ]

        self.assertEqual(len(pids), 4)
        self.assertEqual(len(set(pids)), 4)

        for process in self.master.workers:
            self.assertTrue(process.is_alive())

    def test_all_dangling_graph(self):
        graph = {
            "A": [],
            "B": [],
            "C": [],
            "D": [],
        }

        ranks = initialize_pagerank(graph)

        result = pagerank_iteration(
            master=self.master,
            graph=graph,
            ranks=ranks,
        )

        for rank in result.values():
            self.assertAlmostEqual(rank, 0.25)

        self.assertAlmostEqual(
            sum(result.values()),
            1.0,
        )

    def test_single_node_iteration(self):
        graph = {"A": []}
        ranks = initialize_pagerank(graph)

        result = pagerank_iteration(
            master=self.master,
            graph=graph,
            ranks=ranks,
        )

        self.assertAlmostEqual(result["A"], 1.0)


# Add automated tests
class TestBaselinePageRank(unittest.TestCase):

    def test_convergence_calculation(self):
        old_ranks = {
            "A": 0.25,
            "B": 0.25,
            "C": 0.25,
            "D": 0.25,
        }

        new_ranks = {
            "A": 0.303125,
            "B": 0.196875,
            "C": 0.409375,
            "D": 0.090625,
        }

        difference = calculate_convergence(
            old_ranks,
            new_ranks,
        )

        self.assertAlmostEqual(difference, 0.425)

    def test_identical_ranks_have_zero_error(self):
        ranks = {"A": 0.5, "B": 0.5}

        self.assertAlmostEqual(
            calculate_convergence(ranks, ranks),
            0.0,
        )

    def test_convergence_mismatched_nodes(self):
        old_ranks = {"A": 1.0}
        new_ranks = {"B": 1.0}

        with self.assertRaises(ValueError):
            calculate_convergence(
                old_ranks,
                new_ranks,
            )

    def test_baseline_pagerank_converges(self):
        graph = create_sample_graph()

        result = run_baseline_pagerank(
            graph,
            num_workers=4,
            tolerance=1e-6,
            max_iterations=100,
        )

        self.assertTrue(result["converged"])
        self.assertLess(result["final_error"], 1e-6)
        self.assertAlmostEqual(
            sum(result["ranks"].values()),
            1.0,
        )

    def test_max_iterations_limit(self):
        graph = create_sample_graph()

        result = run_baseline_pagerank(
            graph,
            num_workers=4,
            tolerance=1e-15,
            max_iterations=1,
        )

        self.assertEqual(result["iterations"], 1)
        self.assertFalse(result["converged"])
        self.assertEqual(
            len(result["convergence_history"]),
            1,
        )

    def test_single_node_convergence(self):
        graph = {"A": []}

        result = run_baseline_pagerank(
            graph,
            num_workers=4,
            tolerance=1e-6,
            max_iterations=10,
        )

        self.assertTrue(result["converged"])
        self.assertEqual(result["iterations"], 1)
        self.assertAlmostEqual(
            result["ranks"]["A"],
            1.0,
        )

    def test_all_dangling_graph_convergence(self):
        graph = {
            "A": [],
            "B": [],
            "C": [],
            "D": [],
        }

        result = run_baseline_pagerank(
            graph,
            num_workers=4,
            tolerance=1e-6,
            max_iterations=10,
        )

        self.assertTrue(result["converged"])

        for rank in result["ranks"].values():
            self.assertAlmostEqual(rank, 0.25)

    def test_invalid_tolerance(self):
        graph = create_sample_graph()

        with self.assertRaises(ValueError):
            run_baseline_pagerank(
                graph,
                tolerance=0,
            )

    def test_invalid_max_iterations(self):
        graph = create_sample_graph()

        with self.assertRaises(ValueError):
            run_baseline_pagerank(
                graph,
                max_iterations=0,
            )

    def test_convergence_history_length(self):
        graph = create_sample_graph()

        result = run_baseline_pagerank(
            graph,
            num_workers=4,
            tolerance=1e-6,
            max_iterations=100,
        )

        self.assertEqual(
            len(result["convergence_history"]),
            result["iterations"],
        )


# Add integration tests
class TestIterativePageRankIntegration(unittest.TestCase):

    def test_iterative_pagerank_converges(self):
        graph = create_sample_graph()

        result = run_iterative_pagerank(
            graph=graph,
            num_workers=4,
            tolerance=1e-6,
            max_iterations=100,
        )

        self.assertTrue(result["converged"])
        self.assertLess(result["final_error"], 1e-6)

    def test_iterative_rank_conservation(self):
        graph = create_sample_graph()

        result = run_iterative_pagerank(
            graph=graph,
            num_workers=4,
        )

        self.assertAlmostEqual(
            sum(result["ranks"].values()),
            1.0,
        )

    def test_baseline_and_iterative_results_match(self):
        graph = create_sample_graph()

        baseline = run_baseline_pagerank(
            graph=graph,
            num_workers=4,
            tolerance=1e-6,
            max_iterations=100,
        )

        extended = run_iterative_pagerank(
            graph=graph,
            num_workers=4,
            tolerance=1e-6,
            max_iterations=100,
        )

        for node in graph:
            self.assertAlmostEqual(
                baseline["ranks"][node],
                extended["ranks"][node],
                places=10,
            )

    def test_baseline_and_iterative_iterations_match(self):
        graph = create_sample_graph()

        baseline = run_baseline_pagerank(
            graph=graph,
            num_workers=4,
            tolerance=1e-6,
            max_iterations=100,
        )

        extended = run_iterative_pagerank(
            graph=graph,
            num_workers=4,
            tolerance=1e-6,
            max_iterations=100,
        )

        self.assertEqual(
            baseline["iterations"],
            extended["iterations"],
        )

    def test_iterative_max_iterations(self):
        graph = create_sample_graph()

        result = run_iterative_pagerank(
            graph=graph,
            num_workers=4,
            tolerance=1e-15,
            max_iterations=1,
        )

        self.assertEqual(result["iterations"], 1)
        self.assertFalse(result["converged"])

    def test_iterative_single_node(self):
        graph = {"A": []}

        result = run_iterative_pagerank(
            graph=graph,
            num_workers=4,
        )

        self.assertTrue(result["converged"])
        self.assertAlmostEqual(
            result["ranks"]["A"],
            1.0,
        )

    def test_iterative_all_dangling_graph(self):
        graph = {
            "A": [],
            "B": [],
            "C": [],
            "D": [],
        }

        result = run_iterative_pagerank(
            graph=graph,
            num_workers=4,
        )

        self.assertTrue(result["converged"])

        for rank in result["ranks"].values():
            self.assertAlmostEqual(rank, 0.25)

    def test_iterative_history_length(self):
        graph = create_sample_graph()

        result = run_iterative_pagerank(
            graph=graph,
            num_workers=4,
        )

        self.assertEqual(
            len(result["convergence_history"]),
            result["iterations"],
        )

    def test_iterative_invalid_worker_count(self):
        graph = create_sample_graph()

        with self.assertRaises(ValueError):
            run_iterative_pagerank(
                graph=graph,
                num_workers=0,
            )

    def test_iterative_invalid_tolerance(self):
        graph = create_sample_graph()

        with self.assertRaises(ValueError):
            run_iterative_pagerank(
                graph=graph,
                tolerance=0,
            )


if __name__ == "__main__":
    unittest.main()


if __name__ == "__main__":
    unittest.main()


if __name__ == "__main__":
    unittest.main()


if __name__ == "__main__":
    unittest.main()
