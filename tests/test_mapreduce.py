import unittest

from collections import Counter
from framework.master import Master

LINES = [
    "MapReduce is powerful",
    "MapReduce processes data",
    "Data processing is powerful",
]

class MapReduceTest(unittest.TestCase):
    def test_word_count_matches_counter(self):
        """The result must not depend on how many workers split the input."""
        expected = dict(Counter(word for line in LINES for word in line.lower().split()))

        for workers in (1, 4):
            with self.subTest(workers=workers):
                master = Master(num_workers=workers)
                master.start()
                try:
                    counts = master.run_mapreduce(LINES, "word_count", "sum")
                finally:
                    master.shutdown()
                self.assertEqual(counts, expected)

    def test_failed_task_raises_and_workers_survive(self):
        """A bad record must surface as an error, not a hang, and must not take down the workers."""
        master = Master(num_workers=2)
        master.start()
        try:
            with self.assertRaises(RuntimeError):
                master.run_mapreduce(["fine line", 42], "word_count", "sum")

            counts = master.run_mapreduce(["still works"], "word_count", "sum")
            self.assertEqual(counts, {"still": 1, "works": 1})
        finally:
            master.shutdown()