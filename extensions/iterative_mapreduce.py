
# Reusable iterative execution controller for MapReduce applications.

import math


class IterativeMapReduce:
    """Manage repeated iterations and convergence checking."""

    def __init__(self, max_iterations=100, tolerance=1e-6):
        if isinstance(max_iterations, bool) or not isinstance(
            max_iterations, int
        ) or max_iterations < 1:
            raise ValueError("max_iterations must be a positive integer")

        if (
            isinstance(tolerance, bool)
            or not isinstance(tolerance, (int, float))
            or not math.isfinite(tolerance)
            or tolerance <= 0
        ):
            raise ValueError("tolerance must be a finite positive number")

        self.max_iterations = max_iterations
        self.tolerance = tolerance

    def run(self, initial_state, iteration_fn, convergence_fn):
        """Execute iterations until convergence or the iteration limit.

        iteration_fn(state) -> next_state
        convergence_fn(old_state, new_state) -> nonnegative error
        """

        if not callable(iteration_fn):
            raise TypeError("iteration_fn must be callable")

        if not callable(convergence_fn):
            raise TypeError("convergence_fn must be callable")

        state = initial_state
        convergence_history = []
        converged = False

        for iteration in range(1, self.max_iterations + 1):

            new_state = iteration_fn(state)

            error = convergence_fn(state, new_state)

            if (
                isinstance(error, bool)
                or not isinstance(error, (int, float))
                or not math.isfinite(error)
                or error < 0
            ):
                raise ValueError(
                    "Convergence error must be a finite nonnegative number"
                )

            convergence_history.append(error)

            state = new_state

            if error < self.tolerance:
                converged = True
                break

        return {
            "state": state,
            "iterations": len(convergence_history),
            "converged": converged,
            "final_error": convergence_history[-1],
            "convergence_history": convergence_history,
        }
