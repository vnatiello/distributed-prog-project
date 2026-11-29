# extensions/iterative_mapreduce.py
#
# Reusable iterative execution controller for MapReduce applications.

import math

class IterativeMapReduce:
    # Manage repeated iterations and convergence checking.

    def __init__(self, max_iterations=100, tolerance=1e-6):
        if (isinstance(max_iterations, bool) or (not isinstance(max_iterations, int)) or (max_iterations < 1)):
            raise ValueError("max_iterations must be a positive integer")

        if (isinstance(tolerance, bool) or (not isinstance(tolerance, (int, float))) or (not math.isfinite(tolerance)) or (tolerance <= 0)):
            raise ValueError("tolerance must be a finite positive number")

        self.max_iterations = max_iterations
        self.tolerance = tolerance

    def run(self, initial_state, iteration_fn, convergence_fn):
        # Execute iterations until convergence or the iteration limit.
        #   iteration_fn(state) -> next state
        #   convergence_fn(old_state, new_state) -> nonnegative error
        state = initial_state
        history = []

        for _ in range(self.max_iterations):
            new_state = iteration_fn(state)
            history.append(convergence_fn(state, new_state))
            state = new_state
            if (history[-1] < self.tolerance):
                break

        return {
            "state": state,
            "iterations": len(history),
            "converged": (history[-1] < self.tolerance),
            "final_error": history[-1],
            "convergence_history": history,
        }
