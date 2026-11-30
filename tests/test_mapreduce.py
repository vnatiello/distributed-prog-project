# tests/test_mapreduce.py
#
# Tests for the core MapReduce engine: word count gives the same result at any worker count.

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
        # The result must not depend on how many workers split the input.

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
