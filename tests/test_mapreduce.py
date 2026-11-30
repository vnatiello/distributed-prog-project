# tests/test_mapreduce.py
#
# Tests for the core MapReduce engine: results across worker counts, error handling, and the combiner.

import unittest
from collections import Counter

from baseline.mapper import identity_mapper
from baseline.reducer import sum_reducer
from framework.master import Master

LINES = [
    "MapReduce is powerful",
    "MapReduce processes data",
    "Data processing is powerful",
]

# (key, position) records for sequential testing
FRUITS = ["pear", "apple", "fig", "kiwi", "date", "banana", "cherry"]
RECORDS = [(FRUITS[i % len(FRUITS)], i) for (i) in range(50)]

def sequential_mapreduce(records, mapper, reducer):
    # MapReduce in a single process.
    
    groups = {}

    for input_key, input_value in records:
        for key, value in mapper(input_key, input_value):
            groups.setdefault(key, []).append(value)
    
    return dict(reducer(key, values) for key, values in groups.items())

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

    def test_failed_task_raises_and_workers_survive(self):
        # A bad record must surface as an error, not a hang, and must not take down the workers.
        
        master = Master(num_workers=2)
        master.start()
        
        try:
            with self.assertRaises(RuntimeError):
                master.run_mapreduce([(0, "fine line"), (1, 42)], "word_count", "sum")

            counts = master.run_mapreduce([(0, "still works")], "word_count", "sum")
            self.assertEqual(counts, {"still": 1, "works": 1})
        
        finally:
            master.shutdown()

    def test_matches_sequential_execution(self):
        # With deterministic map and reduce functions, the output must equal a sequential run.
        
        expected = sequential_mapreduce(RECORDS, identity_mapper, sum_reducer)

        for workers in (1, 4):
            with self.subTest(workers=workers):
                master = Master(num_workers=workers)
                master.start()
                
                try:
                    result = master.run_mapreduce(RECORDS, "identity", "sum")
                
                finally:
                    master.shutdown()
                
                self.assertEqual(result, expected)

    def test_combiner_keeps_map_output_small(self):
        # With the combiner each worker sends back one count per distinct word, so ten times as
        # many copies of the same line shouldn't add to what the master receives.
        
        received = {}
        master = Master(num_workers=2, count_bytes=True)
        master.start()
        
        try:
            for copies in (20, 200):
                master.reset_stats()
                master.run_mapreduce(list(enumerate(["the cat and the hat"] * copies)), "word_count", "sum")
                received[copies] = master.stats["bytes_received"]
        
        finally:
            master.shutdown()

        self.assertLess(received[200], 1.1 * received[20])
