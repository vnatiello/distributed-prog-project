# This is a test file. It includes unit tests for the aggregation algorithms and multiprocessing integration tests for the complete All-Reduce workflow.

# tests/test_all_reduce.py

import math
import unittest

from extensions.all_reduce import (
    all_reduce,
    reduce_values,
    validate_number,
    validate_operation,
)

from framework.master import Master
from framework.communication import (
    TASK_ALLREDUCE_GET,
    RESULT_ERROR,
)


class TestAllReduceOperations(unittest.TestCase):

    def test_sum(self):
        self.assertEqual(
            reduce_values([10, 20, 30, 40], "sum"),
            100,
        )

    def test_min(self):
        self.assertEqual(
            reduce_values([10, 20, 30, 40], "min"),
            10,
        )

    def test_max(self):
        self.assertEqual(
            reduce_values([10, 20, 30, 40], "max"),
            40,
        )

    def test_mean(self):
        self.assertEqual(
            reduce_values([10, 20, 30, 40], "mean"),
            25,
        )

    def test_negative_values(self):
        self.assertEqual(
            reduce_values([-10, 5, -3], "sum"),
            -8,
        )

    def test_fractional_values(self):
        self.assertAlmostEqual(
            reduce_values([0.1, 0.2, 0.3], "sum"),
            0.6,
        )

    def test_operation_case_insensitive(self):
        self.assertEqual(
            validate_operation(" SUM "),
            "sum",
        )

    def test_invalid_operation(self):
        with self.assertRaises(ValueError):
            reduce_values([1, 2], "median")

    def test_empty_values(self):
        with self.assertRaises(ValueError):
            reduce_values([], "sum")

    def test_invalid_numeric_input(self):
        with self.assertRaises(ValueError):
            validate_number("invalid")

    def test_boolean_rejected(self):
        with self.assertRaises(ValueError):
            validate_number(True)

    def test_nan_rejected(self):
        with self.assertRaises(ValueError):
            validate_number(math.nan)

    def test_infinity_rejected(self):
        with self.assertRaises(ValueError):
            validate_number(math.inf)

    def test_reference_all_reduce(self):
        result = all_reduce(
            [10, 20, 30, 40],
            "sum",
        )

        self.assertEqual(result["result"], 100)
        self.assertEqual(
            result["worker_results"],
            [100, 100, 100, 100],
        )


class TestDistributedAllReduce(unittest.TestCase):

    def setUp(self):
        self.master = Master(
            num_workers=4,
            timeout=10,
        )
        self.master.start()

    def tearDown(self):
        self.master.shutdown()

    def test_distributed_sum(self):
        result = self.master.run_all_reduce(
            [10, 20, 30, 40],
            "sum",
        )

        self.assertEqual(result["result"], 100)
        self.assertEqual(
            len(result["worker_results"]),
            4,
        )

    def test_distributed_min(self):
        result = self.master.run_all_reduce(
            [10, 20, 30, 40],
            "min",
        )

        self.assertEqual(result["result"], 10)

    def test_distributed_max(self):
        result = self.master.run_all_reduce(
            [10, 20, 30, 40],
            "max",
        )

        self.assertEqual(result["result"], 40)

    def test_distributed_mean(self):
        result = self.master.run_all_reduce(
            [10, 20, 30, 40],
            "mean",
        )

        self.assertEqual(result["result"], 25)

    def test_worker_broadcast_consistency(self):
        self.master.run_all_reduce(
            [10, 20, 30, 40],
            "sum",
        )

        results = self.master.get_allreduce_results()

        self.assertEqual(len(results), 4)

        for result in results:
            self.assertEqual(
                result["value"]["global_result"],
                100,
            )

    def test_multiple_rounds(self):
        first = self.master.run_all_reduce(
            [1, 2, 3, 4],
            "sum",
        )

        second = self.master.run_all_reduce(
            [5, 10, 15, 20],
            "sum",
        )

        self.assertEqual(first["result"], 10)
        self.assertEqual(second["result"], 50)
        self.assertEqual(first["round_id"], 1)
        self.assertEqual(second["round_id"], 2)

        results = self.master.get_allreduce_results()

        for result in results:
            self.assertEqual(
                result["value"]["global_result"],
                50,
            )

    def test_dictionary_worker_inputs(self):
        result = self.master.run_all_reduce(
            {
                1: 10,
                2: 20,
                3: 30,
                4: 40,
            },
            "sum",
        )

        self.assertEqual(result["result"], 100)

    def test_incorrect_worker_count(self):
        with self.assertRaises(ValueError):
            self.master.run_all_reduce(
                [10, 20],
                "sum",
            )

    def test_missing_worker_id(self):
        with self.assertRaises(ValueError):
            self.master.run_all_reduce(
                {
                    1: 10,
                    2: 20,
                    3: 30,
                },
                "sum",
            )

    def test_get_before_first_round(self):
        with self.assertRaises(RuntimeError):
            self.master.get_allreduce_results()

    def test_worker_rejects_unknown_round(self):
        self.master.run_all_reduce(
            [1, 2, 3, 4],
            "sum",
        )

        task_id = self.master.submit(
            1,
            TASK_ALLREDUCE_GET,
            {"round_id": 999},
        )

        result = self.master.collect([task_id])[0]

        self.assertEqual(
            result["status"],
            RESULT_ERROR,
        )

    def test_invalid_value_does_not_break_workers(self):
        with self.assertRaises(ValueError):
            self.master.run_all_reduce(
                [10, 20, math.inf, 40],
                "sum",
            )

        result = self.master.run_all_reduce(
            [1, 2, 3, 4],
            "sum",
        )

        self.assertEqual(result["result"], 10)


class TestAllReduceLifecycle(unittest.TestCase):

    def test_requires_started_master(self):
        master = Master(num_workers=2)

        with self.assertRaises(RuntimeError):
            master.run_all_reduce([1, 2], "sum")

    def test_single_worker(self):
        master = Master(num_workers=1)

        try:
            master.start()

            result = master.run_all_reduce(
                [42],
                "sum",
            )

            self.assertEqual(result["result"], 42)

        finally:
            master.shutdown()


if __name__ == "__main__":
    unittest.main()
