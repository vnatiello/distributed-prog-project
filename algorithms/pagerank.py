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
    return {node: 1 / len(graph) for (node) in graph}

def calculate_dangling_rank(graph, ranks):
    # Total rank held by nodes with no outgoing links.
    return sum(ranks[node] for (node, neighbors) in graph.items() if (not neighbors))

def update_pagerank(graph, incoming_contributions, dangling_rank, damping_factor=0.85):
    # Calculate updated PageRank values for every graph node.
    n = len(graph)
    base = (1 - damping_factor) / n + damping_factor * dangling_rank / n

    return {
        node: base + damping_factor * incoming_contributions.get(node, 0.0)
        for (node) in graph
    }

def calculate_convergence(old_ranks, new_ranks):
    # Calculate the L1 distance between two PageRank vectors.
    return sum(abs(new_ranks[node] - old_ranks[node]) for (node) in old_ranks)

def pagerank_iteration(master, graph, ranks, damping_factor=0.85):
    # One iteration as a plain MapReduce job: every map record carries its node's adjacency list.
    records = [(node, neighbors, ranks[node]) for (node, neighbors) in graph.items()]
    incoming = master.run_mapreduce(records, "pagerank", "pagerank")

    return update_pagerank(graph, incoming, calculate_dangling_rank(graph, ranks), damping_factor)

def cached_pagerank_iteration(master, graph, ranks, damping_factor=0.85):
    # One iteration using the workers' cached graph: only ranks are sent.
    incoming = master.run_cached_mapreduce(ranks)

    return update_pagerank(graph, incoming, calculate_dangling_rank(graph, ranks), damping_factor)

def run_baseline_pagerank(graph, num_workers=4, damping_factor=0.85, tolerance=1e-6, max_iterations=100):
    # Run PageRank with new MapReduce jobs & workers for each iteration.
    validate_graph(graph)
    ranks = initialize_pagerank(graph)
    history = []

    for _ in range(max_iterations):
        master = Master(num_workers=num_workers)
        master.start()

        try:
            new_ranks = pagerank_iteration(master, graph, ranks, damping_factor)
        finally:
            master.shutdown()

        history.append(calculate_convergence(ranks, new_ranks))
        ranks = new_ranks
        if (history[-1] < tolerance):
            break

    return {
        "ranks": ranks,
        "iterations": len(history),
        "converged": history[-1] < tolerance,
        "final_error": history[-1],
        "convergence_history": history,
    }

def run_iterative_pagerank(graph, num_workers=4, damping_factor=0.85, tolerance=1e-6, max_iterations=100):
    # Run PageRank with the same workers for every iteration until the controller commands them to stop.
    validate_graph(graph)
    controller = IterativeMapReduce(max_iterations=max_iterations, tolerance=tolerance)
    master = Master(num_workers=num_workers)

    def page_rank_step(current_ranks):
        # Execute one traditional MapReduce PageRank job.
        return pagerank_iteration(master, graph, current_ranks, damping_factor)

    try:
        # Start workers once and reuse them across iterations.
        master.start()

        # Let the extension control repeated execution.
        result = controller.run(
            initial_state=initialize_pagerank(graph),
            iteration_fn=page_rank_step,
            convergence_fn=calculate_convergence,
        )
    finally:
        master.shutdown()

    return pagerank_result(result)

def run_cached_iterative_pagerank(graph, num_workers=4, damping_factor=0.85, tolerance=1e-6, max_iterations=100):
    # Run iterative PageRank except the graph is sent to and cached by the workers before the first iteration.
    validate_graph(graph)
    controller = IterativeMapReduce(max_iterations=max_iterations, tolerance=tolerance)
    master = Master(num_workers=num_workers)

    try:
        master.start()

        # Cache graph topology once before iterations begin.
        master.initialize_graph_cache(graph)

        def iteration_fn(current_ranks):
            return cached_pagerank_iteration(master, graph, current_ranks, damping_factor)

        result = controller.run(
            initial_state=initialize_pagerank(graph),
            iteration_fn=iteration_fn,
            convergence_fn=calculate_convergence,
        )
    finally:
        master.shutdown()

    return pagerank_result(result)

def pagerank_result(controller_result):
    # Same result format for every PageRank variant.
    result = dict(controller_result)
    result["ranks"] = result.pop("state")

    return result
