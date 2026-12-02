# tests/test_mapreduce.py
#
# Automated tests for our MapReduce engine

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
        # The result shouldn't change based on how many workers split up the input

        expected = dict(Counter(word for line in LINES for word in line.lower().split()))

        for workers in (1, 4):
            with self.subTest(workers=workers):
                master = Master(num_workers=workers)
                master.start()

                try:
                    counts = master.run_mapreduce(list(enumerate(LINES)), "word_count", "sum")

                finally:
                    master.shutdown()

                self.assertEqual(counts, expected)
