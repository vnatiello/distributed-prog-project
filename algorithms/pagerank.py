# algorithms/pagerank.py
#
# PageRank with the MapReduce framework, in three variants:
#    1. Baseline - chains independent MapReduce jobs with fresh workers every iteration
#    2. Iterative - keeps the same set of workers alive for the whole run
#    3. Cached - similar to Iterative except each worker also keeps its part of the graph between iterations

from algorithms.graph_generator import validate_graph
from extensions.iterative_mapreduce import IterativeMapReduce
from framework.master import Master


def initialize_pagerank(graph):
    # Assign an equal initial PageRank score to every node.

    # Validate the graph before initializing PageRank.
    validate_graph(graph)

    num_nodes = len(graph) # Count the number of nodes in the graph

    initial_rank = 1.0 / num_nodes

    ranks = {
        node: initial_rank
        for node in graph
    }

    return ranks


def calculate_dangling_rank(graph, ranks):
    # Calculate total rank held by nodes with no outgoing links.

    if set(graph) != set(ranks):
        raise ValueError(
            "Graph nodes and rank nodes must match"
        )

    dangling_rank = sum(
        ranks[node]
        for node, neighbors in graph.items()
        if not neighbors
    )

    return dangling_rank


def update_pagerank(
    graph,
    incoming_contributions,
    dangling_rank,
    damping_factor=0.85,
):
    # Calculate updated PageRank values for every graph node.

    validate_graph(graph)

    if not 0 <= damping_factor <= 1:
        raise ValueError(
            "damping_factor must be between 0 and 1"
        )

    num_nodes = len(graph)

    if dangling_rank < 0:
        raise ValueError("Dangling rank cannot be negative")

    if not set(incoming_contributions).issubset(graph):
        raise ValueError("Unknown node in contributions")

    teleportation = (1 - damping_factor) / num_nodes

    dangling_share = dangling_rank / num_nodes

    new_ranks = {}

    for node in graph:
        incoming_rank = incoming_contributions.get(node, 0.0)

        new_ranks[node] = (
            teleportation
            + damping_factor * (incoming_rank + dangling_share)
        )

    return new_ranks


def prepare_pagerank_records(graph, ranks):
    # Prepare one Map input record for each graph node: the node is the key, and its links and rank are the value.

    validate_graph(graph)

    if set(graph) != set(ranks):
        raise ValueError(
            "Graph nodes and PageRank nodes must match"
        )

    records = []

    for node, neighbors in graph.items():
        record = (
            node,
            (neighbors, ranks[node]),
        )

        records.append(record)

    return records


def records_to_ranks(records):
    # Take the current rank out of every (node, (neighbors, rank)) record.
    return {node: rank for node, (_, rank) in records}


def pagerank_iteration(
    master,
    records,
    damping_factor=0.85,
):
    # Execute one PageRank iteration using traditional MapReduce.

    # STEP 1: Calculate dangling-node rank.
    dangling_rank = sum(
        rank
        for _, (neighbors, rank) in records
        if not neighbors
    )

    # STEP 2: Execute one traditional MapReduce job. Each node's links travel through the job
    # with it, so the job's output holds everything the next iteration needs.
    job_output = master.run_mapreduce(
        input_data=records,
        map_operation="pagerank",
        reduce_operation="pagerank",
    )

    graph = {node: neighbors for node, (neighbors, _) in job_output.items()}
    incoming_contributions = {node: incoming for node, (_, incoming) in job_output.items()}

    # STEP 3: Calculate updated PageRank scores.
    new_ranks = update_pagerank(
        graph=graph,
        incoming_contributions=incoming_contributions,
        dangling_rank=dangling_rank,
        damping_factor=damping_factor,
    )

    return prepare_pagerank_records(graph, new_ranks)


def calculate_convergence(old_ranks, new_ranks):
    # Calculate the L1 distance between two PageRank vectors.

    if set(old_ranks) != set(new_ranks):
        raise ValueError(
            "Old and new PageRank nodes must match"
        )

    difference = sum(
        abs(new_ranks[node] - old_ranks[node])
        for node in old_ranks
    )

    return difference


def calculate_records_convergence(old_records, new_records):
    # Calculate the L1 distance between the ranks in two sets of records.

    return calculate_convergence(
        records_to_ranks(old_records),
        records_to_ranks(new_records),
    )


def run_baseline_pagerank(
    graph,
    num_workers=4,
    damping_factor=0.85,
    tolerance=1e-6,
    max_iterations=100,
    count_bytes=False,
):
    # Run PageRank using repeated traditional MapReduce jobs.

    validate_graph(graph)

    if num_workers < 1:
        raise ValueError("num_workers must be positive")

    if not 0 <= damping_factor <= 1:
        raise ValueError(
            "damping_factor must be between 0 and 1"
        )

    if tolerance <= 0:
        raise ValueError("tolerance must be positive")

    if max_iterations < 1:
        raise ValueError(
            "max_iterations must be positive"
        )

    records = prepare_pagerank_records(graph, initialize_pagerank(graph)) # Initialize PageRank

    convergence_history = []
    converged = False
    iterations_completed = 0
    iteration_stats = []

    for iteration in range(1, max_iterations + 1): # Execute repeated MapReduce jobs. This loop controls the number of iterations.

        # Each iteration is an independent MapReduce job, so it starts and stops its own workers.
        master = Master(num_workers=num_workers, count_bytes=count_bytes)

        try:
            master.start()

            new_records = pagerank_iteration(
                master=master,
                records=records,
                damping_factor=damping_factor,
            )
            iteration_stats.append(master.take_stats())

        finally:
            master.shutdown()

        difference = calculate_records_convergence(
            records,
            new_records,
        )

        convergence_history.append(difference)

        records = new_records
        iterations_completed = iteration

        print(
            f"Iteration {iteration:3d} | "
            f"Convergence error: {difference:.10f}"
        )

        if difference < tolerance:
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


def run_iterative_pagerank(
    graph,
    num_workers=4,
    damping_factor=0.85,
    tolerance=1e-6,
    max_iterations=100,
    count_bytes=False,
):
    # Run PageRank using the Iterative MapReduce extension.

    # Validate graph and configuration.
    validate_graph(graph)

    if isinstance(num_workers, bool) or not isinstance(
        num_workers, int
    ) or num_workers < 1:
        raise ValueError("num_workers must be a positive integer")

    if not 0 <= damping_factor <= 1:
        raise ValueError("Invalid damping factor")

    # Initialize PageRank scores.
    initial_records = prepare_pagerank_records(graph, initialize_pagerank(graph))

    # Create the reusable iteration controller.
    controller = IterativeMapReduce(
        max_iterations=max_iterations,
        tolerance=tolerance,
    )

    # Create our existing four-worker MapReduce master.
    master = Master(num_workers=num_workers, count_bytes=count_bytes)

    iteration_stats = []

    def page_rank_step(current_records):
        # Execute one traditional MapReduce PageRank job.

        new_records = pagerank_iteration(
            master=master,
            records=current_records,
            damping_factor=damping_factor,
        )
        iteration_stats.append(master.take_stats())

        return new_records

    try:
        # Start workers once and reuse them across iterations.
        master.start()

        # Let the extension control repeated execution.
        result = controller.run(
            initial_state=initial_records,
            iteration_fn=page_rank_step,
            convergence_fn=calculate_records_convergence,
        )

    finally:
        # Always shut down the worker processes.
        master.shutdown()

    # Return the same result format as baseline PageRank.
    return {
        "ranks": records_to_ranks(result["state"]),
        "iterations": result["iterations"],
        "converged": result["converged"],
        "final_error": result["final_error"],
        "convergence_history": result["convergence_history"],
        "iteration_stats": iteration_stats,
    }


def cached_pagerank_iteration(
    master,
    graph,
    ranks,
    damping_factor=0.85,
):
    # Execute one PageRank iteration using cached graph topology.

    # Calculate rank held by dangling nodes.
    dangling_rank = calculate_dangling_rank(
        graph,
        ranks,
    )

    # Execute MapReduce without resending adjacency lists.
    incoming_contributions = master.run_cached_mapreduce(
        graph=graph,
        ranks=ranks,
        map_operation="pagerank_cached",
        reduce_operation="pagerank_cached",
    )

    # Apply damping and redistribute dangling rank.
    new_ranks = update_pagerank(
        graph=graph,
        incoming_contributions=incoming_contributions,
        dangling_rank=dangling_rank,
        damping_factor=damping_factor,
    )

    return new_ranks


def run_cached_iterative_pagerank(
    graph,
    num_workers=4,
    damping_factor=0.85,
    tolerance=1e-6,
    max_iterations=100,
    count_bytes=False,
):
    # Run iterative PageRank using worker-local graph caching.

    validate_graph(graph)

    if not 0 <= damping_factor <= 1:
        raise ValueError(
            "damping_factor must be between 0 and 1"
        )

    initial_ranks = initialize_pagerank(graph)

    controller = IterativeMapReduce(
        max_iterations=max_iterations,
        tolerance=tolerance,
    )

    master = Master(num_workers=num_workers, count_bytes=count_bytes)

    try:
        master.start()

        # Cache graph topology once before iterations begin.
        master.initialize_graph_cache(graph)
        setup_stats = master.take_stats()
        iteration_stats = []

        def iteration_fn(current_ranks):
            new_ranks = cached_pagerank_iteration(
                master=master,
                graph=graph,
                ranks=current_ranks,
                damping_factor=damping_factor,
            )
            iteration_stats.append(master.take_stats())

            return new_ranks

        result = controller.run(
            initial_state=initial_ranks,
            iteration_fn=iteration_fn,
            convergence_fn=calculate_convergence,
        )

        return {
            "ranks": result["state"],
            "iterations": result["iterations"],
            "converged": result["converged"],
            "final_error": result["final_error"],
            "convergence_history": result[
                "convergence_history"
            ],
            "iteration_stats": iteration_stats,
            "setup_stats": setup_stats,
        }

    finally:
        master.shutdown()
