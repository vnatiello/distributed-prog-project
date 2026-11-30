# baseline/reducer.py
#
# Reusable Reduce operations for the baseline MapReduce engine.

def sum_reducer(key, values):
    # Sum all values associated with one key.
    return (key, sum(values))


def pagerank_reducer(key, values):
    # Sum incoming PageRank contributions for one node and reattach its links, taken from the one value
    # that has them.

    links = None
    incoming_rank = 0.0

    for node_links, contribution in values:
        if node_links is not None:
            links = node_links
        incoming_rank += contribution

    return (key, (links, incoming_rank))


def pagerank_cached_reducer(key, values):
    # Sum incoming PageRank contributions for one node.

    incoming_rank = sum(values)

    return (key, incoming_rank)


def kmeans_reducer(key, values):
    # Add up the points assigned to one center and count them. The new center is total / count.

    points = [point for point, _ in values]
    total = tuple(sum(coordinates) for coordinates in zip(*points))
    count = sum(count for _, count in values)

    return (key, (total, count))


REDUCE_OPERATIONS = {
    "sum": sum_reducer,
    "pagerank": pagerank_reducer,
    "pagerank_cached": pagerank_cached_reducer,
    "kmeans": kmeans_reducer,
}


def execute_reduce(operation_name, key, values):
    # Execute a registered Reduce operation.

    if operation_name not in REDUCE_OPERATIONS:
        raise ValueError(
            f"Unknown Reduce operation: {operation_name}"
        )

    reducer = REDUCE_OPERATIONS[operation_name]
    return reducer(key, values)
