# Automated tests for our MapReduce engine

# Tests for the traditional MapReduce framework.

import unittest

from baseline.mapper import execute_map
from baseline.reducer import execute_reduce
from framework.master import Master


class TestMapReduce(unittest.TestCase):

    def setUp(self):
        self.master = Master(num_workers=4)
        self.master.start()

    def tearDown(self):
        self.master.shutdown()

    def test_mapper(self):
        result = execute_map("emit_one", "apple")
        self.assertEqual(result, [("apple", 1)])

    def test_reducer(self):
        result = execute_reduce(
            "sum", "apple", [1, 1, 1]
        )
        self.assertEqual(result, ("apple", 3))

    def test_shuffle(self):
        pairs = [
            ("apple", 1),
            ("banana", 1),
            ("apple", 2),
        ]

        result = self.master.shuffle(pairs)

        self.assertEqual(
            result,
            {
                "apple": [1, 2],
                "banana": [1],
            }
        )

    def test_complete_mapreduce(self):
        data = [
            "apple",
            "banana",
            "apple",
            "orange",
        ]

        result = self.master.run_mapreduce(
            data,
            "emit_one",
            "sum",
        )

        self.assertEqual(
            result,
            {
                "apple": 2,
                "banana": 1,
                "orange": 1,
            }
        )

    def test_empty_input(self):
        result = self.master.run_mapreduce(
            [],
            "emit_one",
            "sum",
        )

        self.assertEqual(result, {})

    def test_multiple_workers(self):
        data = ["a", "b", "c", "d"]

        result = self.master.run_mapreduce(
            data,
            "emit_one",
            "sum",
        )

        self.assertEqual(
            result,
            {"a": 1, "b": 1, "c": 1, "d": 1}
        )

        self.assertEqual(len(self.master.workers), 4)

        self.assertEqual(
            len({p.pid for p in self.master.workers}),
            4
        )

    def test_unknown_mapper(self):
        with self.assertRaises(RuntimeError):
            self.master.run_mapreduce(
                ["apple"],
                "unknown_mapper",
                "sum",
            )

    def test_unknown_reducer(self):
        with self.assertRaises(RuntimeError):
            self.master.run_mapreduce(
                ["apple"],
                "emit_one",
                "unknown_reducer",
            )


if __name__ == "__main__":
    unittest.main()
