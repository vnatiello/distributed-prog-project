# extensions/iterative_mapreduce.py
#
# Controller that repeats a MapReduce step until it converges


class IterativeMapReduce:
    # Run the iterations and check for convergence after each one

    def __init__(self, max_iterations=100, tolerance=1e-6):
        self.max_iterations = max_iterations
        self.tolerance = tolerance

    def run(self, initial_state, iteration_fn, convergence_fn):
        # Keep running iterations until the error drops below the tolerance or we hit
        # max_iterations.

        state = initial_state
        convergence_history = []
        converged = False

        for iteration in range(1, self.max_iterations + 1):
            new_state = iteration_fn(state)
            error = convergence_fn(state, new_state)

            convergence_history.append(error)

            state = new_state

            if (error < self.tolerance):
                converged = True
                break

        return {
            "state": state,
            "iterations": len(convergence_history),
            "converged": converged,
            "final_error": convergence_history[-1],
            "convergence_history": convergence_history,
        }
