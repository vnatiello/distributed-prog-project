# Reusable Reduce operations for the baseline MapReduce engine.

# The Reducer receives one key and all the values associated with it.

def sum_reducer(key, values):
    # Sum all values associated with one key.
    return (key, sum(values))


def collect_reducer(key, values):
    # Collect values associated with one key.
    return (key, list(values))



def pagerank_reducer(key, values):
    """Sum incoming PageRank contributions for one node."""

    incoming_rank = sum(values)

    return (key, incoming_rank)

REDUCE_OPERATIONS = {
    "sum": sum_reducer,
    "collect": collect_reducer,
    "pagerank": pagerank_reducer,
}

def execute_reduce(operation_name, key, values):
    # Execute a registered Reduce operation.

    if operation_name not in REDUCE_OPERATIONS:
        raise ValueError(
            f"Unknown Reduce operation: {operation_name}"
        )

    reducer = REDUCE_OPERATIONS[operation_name]
    return reducer(key, values)
