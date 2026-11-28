import unittest

from extensions.iterative_mapreduce import IterativeMapReduce
from framework.master import Master

def change(old, new):
    return abs(old - new)

class IterativeControllerTest(unittest.TestCase):
    def test_stops_at_first_iteration_below_tolerance(self):
        """Halving from 1.0, the change first drops below 1e-3 at iteration 10 (1/1024)."""
        controller = IterativeMapReduce(max_iterations=100, tolerance=1e-3)
        result = controller.run(1.0, lambda x: x / 2, change)

        self.assertTrue(result["converged"])
        self.assertEqual(result["iterations"], 10)

    def test_reports_nonconvergence_at_limit(self):
        """A computation that never settles must stop at the limit and report it didn't converge."""
        controller = IterativeMapReduce(max_iterations=5, tolerance=1e-3)
        result = controller.run(0, lambda x: x + 1, change)

        self.assertFalse(result["converged"])
        self.assertEqual(result["iterations"], 5)
        self.assertEqual(result["state"], 5)

class AllReduceTest(unittest.TestCase):
    def test_every_worker_holds_the_global_result(self):
        """All-Reduce means every worker ends up holding the same, correct aggregate."""
        values = [1.5, -2.0, 4.0]
        expected = {"sum": 3.5, "min": -2.0, "max": 4.0, "mean": 3.5 / 3}

        master = Master(num_workers=len(values))
        master.start()
        try:
            for operation, value in expected.items():
                with self.subTest(operation=operation):
                    result = master.run_all_reduce(values, operation)
                    self.assertAlmostEqual(result["result"], value)

                    for worker in master.get_allreduce_results():
                        self.assertAlmostEqual(worker["value"]["global_result"], value)
        finally:
            master.shutdown()