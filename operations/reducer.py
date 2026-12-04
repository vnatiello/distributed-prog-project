# operations/reducer.py
#
# Reduce functions the workers can run, looked up by name


def sum_reducer(key, values):
    return (key, sum(values))


def pagerank_reducer(key, values):
    # Add up the rank sent to this node and put its links back on. Only one of
    # the values carries the links, the others have None there

    links = None
    incoming_rank = 0.0

    for node_links, contribution in values:
        if (node_links is not None):
            links = node_links
        incoming_rank += contribution

    return (key, (links, incoming_rank))


def pagerank_cached_reducer(key, values):
    # Add up the rank sent to this node

    incoming_rank = sum(values)

    return (key, incoming_rank)


def kmeans_reducer(key, values):
    # Add up the points assigned to this center and count them. The master
    # divides the total by the count to get the new center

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
    if (operation_name not in REDUCE_OPERATIONS):
        raise ValueError(f"Unknown Reduce operation: {operation_name}")

    reducer = REDUCE_OPERATIONS[operation_name]

    return reducer(key, values)
