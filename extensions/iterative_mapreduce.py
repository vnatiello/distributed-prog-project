# extensions/iterative_mapreduce.py
#
# Reusable iterative execution controller for MapReduce applications.

class IterativeMapReduce:
    # Manage repeated iterations and convergence checking.

    def __init__(self, max_iterations=100, tolerance=1e-6):
        self.max_iterations = max_iterations
        self.tolerance = tolerance
        self.history = []

    def record(self, change):
        # Call once per iteration with how far the state moved.
        self.history.append(change)

    def converged(self):
        return ((len(self.history) > 0) and (self.history[-1] < self.tolerance))

    def should_continue(self):
        # Keep iterating until the last change is below the tolerance or the limit is reached.
        return ((not self.converged()) and (len(self.history) < self.max_iterations))

    def summary(self):
        return {
            "iterations": len(self.history),
            "converged": self.converged(),
            "final_error": self.history[-1],
            "convergence_history": self.history,
        }
