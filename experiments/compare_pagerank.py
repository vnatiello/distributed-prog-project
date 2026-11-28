# Create a reusable correctness comparison function

"""Correctness comparison for baseline and iterative PageRank."""

import math

from algorithms.pagerank import (
    run_baseline_pagerank,
    run_iterative_pagerank,
)


def compare_pagerank(
    graph,
    num_workers=4,
    damping_factor=0.85,
    tolerance=1e-6,
    max_iterations=100,
    comparison_tolerance=1e-10,
):
    # Compare baseline and extended PageRank for correctness.

    if (
        not isinstance(comparison_tolerance, (int, float))
        or isinstance(comparison_tolerance, bool)
        or not math.isfinite(comparison_tolerance)
        or comparison_tolerance <= 0
    ):
        raise ValueError(
            "comparison_tolerance must be finite and positive"
        )

    options = {
        "graph": graph,
        "num_workers": num_workers,
        "damping_factor": damping_factor,
        "tolerance": tolerance,
        "max_iterations": max_iterations,
    }

    baseline = run_baseline_pagerank(**options)
    extended = run_iterative_pagerank(**options)

    nodes = list(graph)

    rank_differences = {
        node: abs(
            baseline["ranks"][node]
            - extended["ranks"][node]
        )
        for node in nodes
    }

    max_rank_difference = max(rank_differences.values())

    baseline_total = sum(baseline["ranks"].values())
    extended_total = sum(extended["ranks"].values())

    baseline_history = baseline["convergence_history"]
    extended_history = extended["convergence_history"]

    same_history_length = (
        len(baseline_history) == len(extended_history)
    )

    history_differences = [
        abs(a - b)
        for a, b in zip(
            baseline_history,
            extended_history,
        )
    ]

    max_history_difference = max(
        history_differences,
        default=0.0,
    )

    same_iterations = (
        baseline["iterations"] == extended["iterations"]
    )

    same_convergence_status = (
        baseline["converged"] == extended["converged"]
    )

    ranks_match = (
        max_rank_difference <= comparison_tolerance
    )

    histories_match = (
        same_history_length
        and max_history_difference <= comparison_tolerance
    )

    rank_conservation = (
        abs(baseline_total - 1.0) <= comparison_tolerance
        and abs(extended_total - 1.0) <= comparison_tolerance
    )

    passed = all([
        ranks_match,
        same_iterations,
        same_convergence_status,
        histories_match,
        rank_conservation,
    ])

    return {
        "passed": passed,
        "baseline": baseline,
        "extended": extended,
        "max_rank_difference": max_rank_difference,
        "max_history_difference": max_history_difference,
        "same_iterations": same_iterations,
        "same_convergence_status": same_convergence_status,
        "histories_match": histories_match,
        "rank_conservation": rank_conservation,
        "baseline_total": baseline_total,
        "extended_total": extended_total,
    }
