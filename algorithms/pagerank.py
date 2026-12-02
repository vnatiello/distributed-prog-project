# algorithms/pagerank.py
#
# PageRank on the MapReduce framework. There are three versions:
#    1. Baseline - runs a separate MapReduce job with new workers every iteration
#    2. Iterative - keeps the same workers alive for the whole run
#    3. Cached - same as Iterative, but each worker also holds onto its part of
#       the graph between iterations

from algorithms.graph_generator import validate_graph
from extensions.iterative_mapreduce import IterativeMapReduce
from framework.master import Master


def initialize_pagerank(graph):
    num_nodes = len(graph) # Count the number of nodes in the graph

    # Give every node the same starting rank
    initial_rank = 1.0 / num_nodes
    ranks = {node: initial_rank for node in graph}

    return ranks


def update_pagerank(graph, incoming_contributions, dangling_rank, damping_factor=0.85):
    num_nodes = len(graph)
    teleportation = (1 - damping_factor) / num_nodes
    dangling_share = dangling_rank / num_nodes
    new_ranks = {}

    for node in graph:
        incoming_rank = incoming_contributions.get(node, 0.0)
        new_ranks[node] = teleportation + damping_factor * (incoming_rank + dangling_share)

    return new_ranks


def prepare_pagerank_records(graph, ranks):
    records = []

    # Build one map input record per node.
    for node, neighbors in graph.items():
        record = (node, (neighbors, ranks[node]))

        records.append(record)

    return records


def records_to_ranks(records):
    # Pull the rank out of each (node, (neighbors, rank)) record
    return {node: rank for node, (_, rank) in records}


def pagerank_iteration(master, records, damping_factor=0.85):
    # First add up the rank sitting on nodes with no outgoing links
    dangling_rank = sum(rank for _, (neighbors, rank) in records if (not neighbors))

    # Next run one traditional MapReduce job
    job_output = master.run_mapreduce(input_data=records, map_operation="pagerank", reduce_operation="pagerank")
    graph = {node: neighbors for node, (neighbors, _) in job_output.items()}
    incoming_contributions = {node: incoming for node, (_, incoming) in job_output.items()}

    # Last, calculate the new ranks
    new_ranks = update_pagerank(graph, incoming_contributions, dangling_rank, damping_factor)

    return prepare_pagerank_records(graph, new_ranks)


def calculate_convergence(old_ranks, new_ranks):
    difference = sum(abs(new_ranks[node] - old_ranks[node]) for node in old_ranks)

    return difference


def calculate_records_convergence(old_records, new_records):
    return calculate_convergence(records_to_ranks(old_records), records_to_ranks(new_records))


def run_baseline_pagerank(
    graph,
    num_workers=4,
    damping_factor=0.85,
    tolerance=1e-6,
    max_iterations=100,
    count_bytes=False,
):
    # First validate the graph
    validate_graph(graph)

    records = prepare_pagerank_records(graph, initialize_pagerank(graph)) # Initialize PageRank
    convergence_history = []
    converged = False
    iterations_completed = 0
    iteration_stats = []

    # Execute repeated MapReduce jobs. This loop controls the number of iterations.
    for iteration in range(1, max_iterations + 1):
        # Every iteration is its own MapReduce job and starts and stops its own workers
        master = Master(num_workers, count_bytes=count_bytes)

        try:
            master.start()

            new_records = pagerank_iteration(master, records, damping_factor)
            iteration_stats.append(master.take_stats())

        finally:
            master.shutdown()

        difference = calculate_records_convergence(records, new_records)

        convergence_history.append(difference)

        records = new_records
        iterations_completed = iteration

        print(f"Iteration {iteration:3d} | Convergence error: {difference:.10f}")

        if (difference < tolerance):
            converged = True
            break

    return {
        "ranks": records_to_ranks(records),
        "iterations": iterations_completed,
        "converged": converged,
        "final_error": convergence_history[-1],
        "convergence_history": convergence_history,
        "iteration_stats": iteration_stats,
    }


# Implement the extended PageRank function
def run_iterative_pagerank(
    graph,
    num_workers=4,
    damping_factor=0.85,
    tolerance=1e-6,
    max_iterations=100,
    count_bytes=False,
):
    validate_graph(graph)

    # Set up the starting ranks
    initial_records = prepare_pagerank_records(graph, initialize_pagerank(graph))

    # Create the controller that repeats each iteration
    controller = IterativeMapReduce(max_iterations, tolerance)
    master = Master(num_workers, count_bytes=count_bytes)
    iteration_stats = []

    def page_rank_step(current_records):
        new_records = pagerank_iteration(master, current_records, damping_factor)
        iteration_stats.append(master.take_stats())

        return new_records

    try:
        # Start the workers once and reuse them for every iteration
        master.start()

        # Let the iterative extension repeat the step until it converges
        result = controller.run(initial_records, page_rank_step, calculate_records_convergence)

    finally:
        master.shutdown()

    return {
        "ranks": records_to_ranks(result["state"]),
        "iterations": result["iterations"],
        "converged": result["converged"],
        "final_error": result["final_error"],
        "convergence_history": result["convergence_history"],
        "iteration_stats": iteration_stats,
    }


def run_cached_iterative_pagerank(
    graph,
    num_workers=4,
    damping_factor=0.85,
    tolerance=1e-6,
    max_iterations=100,
    count_bytes=False,
):
    # First validate the graph
    validate_graph(graph)

    initial_ranks = initialize_pagerank(graph)
    controller = IterativeMapReduce(max_iterations, tolerance)
    master = Master(num_workers, count_bytes=count_bytes)

    try:
        # Start the workers once and reuse them for every iteration
        master.start()

        # Send each worker its part of the graph once before the first iteration
        master.initialize_graph_cache(graph)

        setup_stats = master.take_stats()
        iteration_stats = []

        def iteration_fn(current_ranks):
            dangling_rank = sum(current_ranks[node] for node, neighbors in graph.items() if (not neighbors))
            incoming_contributions = master.run_cached_mapreduce(graph, current_ranks)
            new_ranks = update_pagerank(graph, incoming_contributions, dangling_rank, damping_factor)
            iteration_stats.append(master.take_stats())

            return new_ranks

        result = controller.run(initial_ranks, iteration_fn, calculate_convergence)

        return {
            "ranks": result["state"],
            "iterations": result["iterations"],
            "converged": result["converged"],
            "final_error": result["final_error"],
            "convergence_history": result["convergence_history"],
            "iteration_stats": iteration_stats,
            "setup_stats": setup_stats,
        }

    finally:
        master.shutdown()
