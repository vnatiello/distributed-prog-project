
# Tests for the generic Iterative MapReduce controller.

import unittest

from extensions.iterative_mapreduce import IterativeMapReduce


class TestIterativeMapReduce(unittest.TestCase):

    def test_converges_to_zero(self):
        controller = IterativeMapReduce(
            max_iterations=100,
            tolerance=1e-6,
        )

        result = controller.run(
            initial_state=8.0,
            iteration_fn=lambda x: x / 2,
            convergence_fn=lambda old, new: abs(new - old),
        )

        self.assertTrue(result["converged"])
        self.assertLess(result["final_error"], 1e-6)
        self.assertLess(abs(result["state"]), 1e-5)

    def test_max_iterations(self):
        controller = IterativeMapReduce(
            max_iterations=3,
            tolerance=1e-12,
        )

        result = controller.run(
            initial_state=8.0,
            iteration_fn=lambda x: x / 2,
            convergence_fn=lambda old, new: abs(new - old),
        )

        self.assertEqual(result["iterations"], 3)
        self.assertFalse(result["converged"])
        self.assertEqual(result["state"], 1.0)

    def test_immediate_convergence(self):
        controller = IterativeMapReduce(
            max_iterations=10,
            tolerance=1e-6,
        )

        result = controller.run(
            initial_state=5,
            iteration_fn=lambda x: x,
            convergence_fn=lambda old, new: abs(new - old),
        )

        self.assertTrue(result["converged"])
        self.assertEqual(result["iterations"], 1)
        self.assertEqual(result["final_error"], 0)

    def test_convergence_history(self):
        controller = IterativeMapReduce(
            max_iterations=3,
            tolerance=1e-12,
        )

        result = controller.run(
            initial_state=8.0,
            iteration_fn=lambda x: x / 2,
            convergence_fn=lambda old, new: abs(new - old),
        )

        self.assertEqual(
            result["convergence_history"],
            [4.0, 2.0, 1.0],
        )

    def test_dictionary_state(self):
        controller = IterativeMapReduce(
            max_iterations=2,
            tolerance=1e-12,
        )

        result = controller.run(
            initial_state={"A": 8.0, "B": 4.0},
            iteration_fn=lambda ranks: {
                node: value / 2
                for node, value in ranks.items()
            },
            convergence_fn=lambda old, new: sum(
                abs(new[node] - old[node])
                for node in old
            ),
        )

        self.assertEqual(
            result["state"],
            {"A": 2.0, "B": 1.0},
        )

    def test_invalid_max_iterations(self):
        with self.assertRaises(ValueError):
            IterativeMapReduce(max_iterations=0)

    def test_invalid_tolerance(self):
        with self.assertRaises(ValueError):
            IterativeMapReduce(tolerance=0)

    def test_invalid_iteration_function(self):
        controller = IterativeMapReduce()

        with self.assertRaises(TypeError):
            controller.run(
                initial_state=1,
                iteration_fn=None,
                convergence_fn=lambda old, new: 0,
            )

    def test_invalid_convergence_function(self):
        controller = IterativeMapReduce()

        with self.assertRaises(TypeError):
            controller.run(
                initial_state=1,
                iteration_fn=lambda x: x,
                convergence_fn=None,
            )

    def test_invalid_convergence_error(self):
        controller = IterativeMapReduce()

        with self.assertRaises(ValueError):
            controller.run(
                initial_state=1,
                iteration_fn=lambda x: x,
                convergence_fn=lambda old, new: -1,
            )


if __name__ == "__main__":
    unittest.main()
