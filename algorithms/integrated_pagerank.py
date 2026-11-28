
# Integrating Iterative MapReduce and All-Reduce with PageRank
#
# In each iteration, the framework calculates the total rank mass held by dangling nodes. That total is required to redistribute rank fairly among all graph nodes.
#
# Integrated PageRank using:
# 1. Iterative MapReduce
# 2. Worker-local graph caching
# 3. Master-coordinated All-Reduce
#
# This implementation reuses the existing framework
# without changing previously tested components.

import math
from time import perf_counter

from algorithms.graph_generator import validate_graph
from algorithms.pagerank import (
    initialize_pagerank,
    update_pagerank,
    calculate_convergence,
)

from extensions.iterative_mapreduce import IterativeMapReduce
from framework.master import Master


def validate_integrated_parameters(
    graph,
    num_workers,
    damping_factor,
    tolerance,
    max_iterations,
):
    # Validate configuration before starting workers.

    validate_graph(graph)

    if type(num_workers) is not int or num_workers < 1:
        raise ValueError("num_workers must be a positive integer")

    if (
        isinstance(damping_factor, bool)
        or not isinstance(damping_factor, (int, float))
        or not math.isfinite(damping_factor)
        or not 0 <= damping_factor <= 1
    ):
        raise ValueError(
            "damping_factor must be between 0 and 1"
        )

    if (
        isinstance(tolerance, bool)
        or not isinstance(tolerance, (int, float))
        or not math.isfinite(tolerance)
        or tolerance <= 0
    ):
        raise ValueError(
            "tolerance must be a finite positive number"
        )

    if (
        type(max_iterations) is not int
        or max_iterations < 1
    ):
        raise ValueError(
            "max_iterations must be a positive integer"
        )


def calculate_partition_dangling_mass(
    partition,
    ranks,
):
    # Calculate the rank mass of dangling nodes
    # belonging to one graph partition.
    # A dangling node has no outgoing edges.
    
    total = 0.0

    for node, neighbors in partition.items():
        if not neighbors:
            total += ranks[node]

    return total


def calculate_partition_convergence(
    partition,
    old_ranks,
    new_ranks,
):
    # Calculate the local L1 convergence error
    # for the nodes belonging to one partition.

    total = 0.0

    for node in partition:
        total += abs(
            new_ranks[node] - old_ranks[node]
        )

    return total


def calculate_partition_values(
    partitions,
    calculation_fn,
    *args,
):
    
    # Calculate one local subtotal per worker.
    # The returned dictionary maps worker IDs
    # to numeric contributions for All-Reduce.
    
    return {
        worker_id: calculation_fn(
            partition,
            *args,
        )
        for worker_id, partition in partitions.items()
    }


def run_integrated_pagerank(
    graph,
    num_workers=4,
    damping_factor=0.85,
    tolerance=1e-6,
    max_iterations=100,
):
    """
    Run PageRank with both framework extensions.

    Algorithm:
      1. Start master and worker processes.
      2. Partition and cache graph topology.
      3. Initialize uniform PageRank values.
      4. Run cached MapReduce for each iteration.
      5. Use All-Reduce SUM for dangling rank mass.
      6. Update PageRank.
      7. Use All-Reduce SUM for convergence error.
      8. Repeat until convergence or iteration limit.

    Returns:
        ranks
        iterations
        converged
        final_error
        convergence_history
        dangling_mass_history
        allreduce_rounds
        elapsed_time
        num_workers
    """

    validate_integrated_parameters(
        graph,
        num_workers,
        damping_factor,
        tolerance,
        max_iterations,
    )

    initial_ranks = initialize_pagerank(graph)

    controller = IterativeMapReduce(
        max_iterations=max_iterations,
        tolerance=tolerance,
    )

    master = Master(num_workers=num_workers)

    dangling_mass_history = []
    convergence_history = []

    start_time = perf_counter()

    try:
        master.start()

        cache_information = (
            master.initialize_graph_cache(graph)
        )

        partitions = cache_information["partitions"]

        def iteration_fn(current_ranks):
            """
            Execute one integrated PageRank iteration.
            """

            # PHASE 1: LOCAL DANGLING CONTRIBUTIONS

            dangling_contributions = (
                calculate_partition_values(
                    partitions,
                    calculate_partition_dangling_mass,
                    current_ranks,
                )
            )

            # PHASE 2: ALL-REDUCE DANGLING MASS

            dangling_result = master.run_all_reduce(
                dangling_contributions,
                operation="sum",
            )

            dangling_mass = dangling_result["result"]

            dangling_mass_history.append(
                dangling_mass
            )

            # PHASE 3: CACHED MAPREDUCE

            incoming_contributions = (
                master.run_cached_mapreduce(
                    graph=graph,
                    ranks=current_ranks,
                    map_operation="pagerank",
                    reduce_operation="pagerank",
                )
            )

            # PHASE 4: UPDATE PAGERANK

            new_ranks = update_pagerank(
                graph=graph,
                incoming_contributions=(
                    incoming_contributions
                ),
                dangling_rank=dangling_mass,
                damping_factor=damping_factor,
            )

            return new_ranks

        def convergence_fn(old_ranks, new_ranks):
            # Use All-Reduce SUM to calculate the
            # global L1 convergence error.

            local_errors = (
                calculate_partition_values(
                    partitions,
                    calculate_partition_convergence,
                    old_ranks,
                    new_ranks,
                )
            )

            global_error_result = (
                master.run_all_reduce(
                    local_errors,
                    operation="sum",
                )
            )

            global_error = global_error_result["result"]

            convergence_history.append(
                global_error
            )

            return global_error

        # PHASE 5: ITERATIVE EXECUTION CONTROLLER
        controller_result = controller.run(
            initial_state=initial_ranks,
            iteration_fn=iteration_fn,
            convergence_fn=convergence_fn,
        )

        final_ranks = controller_result["state"]

        # Each iteration performs two All-Reduce rounds:
        # one for dangling mass, one for convergence.
        expected_rounds = (
            2 * controller_result["iterations"]
        )

        if master.allreduce_round != expected_rounds:
            raise RuntimeError(
                "Unexpected All-Reduce round count"
            )

        # Verify the final convergence result was
        # distributed consistently to all workers.
        final_worker_results = (
            master.get_allreduce_results()
        )

        final_error = controller_result["final_error"]

        for worker_result in final_worker_results:
            received = worker_result["value"][
                "global_result"
            ]

            if not math.isclose(
                received,
                final_error,
                rel_tol=1e-12,
                abs_tol=1e-12,
            ):
                raise RuntimeError(
                    "Final All-Reduce verification failed"
                )

        elapsed_time = (
            perf_counter() - start_time
        )

        return {
            "ranks": final_ranks,
            "iterations": controller_result[
                "iterations"
            ],
            "converged": controller_result[
                "converged"
            ],
            "final_error": final_error,
            "convergence_history": (
                convergence_history
            ),
            "dangling_mass_history": (
                dangling_mass_history
            ),
            "allreduce_rounds": (
                master.allreduce_round
            ),
            "elapsed_time": elapsed_time,
            "num_workers": num_workers,
        }

    finally:
        master.shutdown()
