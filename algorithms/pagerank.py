# Implement PageRank initialization

# Baseline PageRank algorithm using traditional MapReduce.

from algorithms.graph_generator import validate_graph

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
    # Calculate total rank held by nodes with no outgoing links."""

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


# Update PageRank values based on incoming contributions and dangling rank.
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

# Prepare MapReduce input records for PageRank computation.
def prepare_pagerank_records(graph, ranks):
    """Prepare one Map input record for each graph node."""

    validate_graph(graph)

    if set(graph) != set(ranks):
        raise ValueError(
            "Graph nodes and PageRank nodes must match"
        )

    records = []

    for node, neighbors in graph.items():
        record = (
            node,
            neighbors,
            ranks[node],
        )

        records.append(record)

    return records

# Execute one PageRank iteration using traditional MapReduce.
def pagerank_iteration(
    master,
    graph,
    ranks,
    damping_factor=0.85,
):
    """Execute one PageRank iteration using traditional MapReduce."""

    # STEP 1: Prepare Map input records.
    records = prepare_pagerank_records(graph, ranks)

    # STEP 2: Calculate dangling-node rank.
    dangling_rank = calculate_dangling_rank(
        graph,
        ranks,
    )

    # STEP 3: Execute one traditional MapReduce job.
    incoming_contributions = master.run_mapreduce(
        input_data=records,
        map_operation="pagerank",
        reduce_operation="pagerank",
    )

    # STEP 4: Calculate updated PageRank scores.
    new_ranks = update_pagerank(
        graph=graph,
        incoming_contributions=incoming_contributions,
        dangling_rank=dangling_rank,
        damping_factor=damping_factor,
    )

    return new_ranks


# Implement the convergence calculation
def calculate_convergence(old_ranks, new_ranks):
    """Calculate the L1 distance between two PageRank vectors."""

    if set(old_ranks) != set(new_ranks):
        raise ValueError(
            "Old and new PageRank nodes must match"
        )

    difference = sum(
        abs(new_ranks[node] - old_ranks[node])
        for node in old_ranks
    )

    return difference


# Implement repeated baseline PageRank execution
def run_baseline_pagerank(
    graph,
    num_workers=4,
    damping_factor=0.85,
    tolerance=1e-6,
    max_iterations=100,
):
    # Run PageRank using repeated traditional MapReduce jobs.

    from framework.master import Master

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

    ranks = initialize_pagerank(graph) # Initialize PageRank 

    master = Master(num_workers=num_workers) # create the master and start its workers

    convergence_history = []
    converged = False
    iterations_completed = 0

    try:
        master.start() 

        for iteration in range(1, max_iterations + 1): # Execute repeated MapReduce jobs. This loop controls the number of iterations.

            new_ranks = pagerank_iteration(
                master=master,
                graph=graph,
                ranks=ranks,
                damping_factor=damping_factor,
            )
#
            difference = calculate_convergence(
                ranks,
                new_ranks,
            )

            convergence_history.append(difference)

            ranks = new_ranks
            iterations_completed = iteration

            print(
                f"Iteration {iteration:3d} | "
                f"Convergence error: {difference:.10f}"
            )

            if difference < tolerance:
                converged = True
                break

    finally:
        master.shutdown()

    return {
        "ranks": ranks,
        "iterations": iterations_completed,
        "converged": converged,
        "final_error": convergence_history[-1],
        "convergence_history": convergence_history,
    }


# Implement the extended PageRank function
def run_iterative_pagerank(
    graph,
    num_workers=4,
    damping_factor=0.85,
    tolerance=1e-6,
    max_iterations=100,
):
    # Run PageRank using the Iterative MapReduce extension.

    from framework.master import Master
    from extensions.iterative_mapreduce import IterativeMapReduce

    # Validate graph and configuration.
    validate_graph(graph)

    if isinstance(num_workers, bool) or not isinstance(
        num_workers, int
    ) or num_workers < 1:
        raise ValueError("num_workers must be a positive integer")

    if not 0 <= damping_factor <= 1:
        raise ValueError("Invalid damping factor")

    # Initialize PageRank scores.
    initial_ranks = initialize_pagerank(graph)

    # Create the reusable iteration controller.
    controller = IterativeMapReduce(
        max_iterations=max_iterations,
        tolerance=tolerance,
    )

    # Create our existing four-worker MapReduce master.
    master = Master(num_workers=num_workers)
    # Execute one traditional MapReduce PageRank job.

    def page_rank_step(current_ranks):
        # Execute one traditional MapReduce PageRank job.

        return pagerank_iteration(
            master=master,
            graph=graph,
            ranks=current_ranks,
            damping_factor=damping_factor,
        )

    try:
        # Start workers once and reuse them across iterations.
        master.start()

        # Let the extension control repeated execution.
        result = controller.run(
            initial_state=initial_ranks,
            iteration_fn=page_rank_step,
            convergence_fn=calculate_convergence,
        )

    finally:
        # Always shut down the worker processes.
        master.shutdown()

    # Return the same result format as baseline PageRank.
    return {
        "ranks": result["state"],
        "iterations": result["iterations"],
        "converged": result["converged"],
        "final_error": result["final_error"],
        "convergence_history": result["convergence_history"],
    }


# Implement cached PageRank iteration
def cached_pagerank_iteration(
    master,
    graph,
    ranks,
    damping_factor=0.85,
):
    """
    Execute one PageRank iteration using cached graph topology.

    The master must already be started and the graph cached.
    """

    # Calculate rank held by dangling nodes.
    dangling_rank = calculate_dangling_rank(
        graph,
        ranks,
    )

    # Execute MapReduce without resending adjacency lists.
    incoming_contributions = master.run_cached_mapreduce(
        graph=graph,
        ranks=ranks,
        map_operation="pagerank",
        reduce_operation="pagerank",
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
):
    """
    Run iterative PageRank using worker-local graph caching.

    Graph topology is distributed once.
    Each iteration sends only node identifiers and ranks.
    """

    from framework.master import Master
    from extensions.iterative_mapreduce import IterativeMapReduce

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

    master = Master(num_workers=num_workers)

    try:
        master.start()

        # Cache graph topology once before iterations begin.
        master.initialize_graph_cache(graph)

        def iteration_fn(current_ranks):
            return cached_pagerank_iteration(
                master=master,
                graph=graph,
                ranks=current_ranks,
                damping_factor=damping_factor,
            )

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
        }

    finally:
        master.shutdown()


