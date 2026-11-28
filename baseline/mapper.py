
# Reusable Map operations for the baseline MapReduce engine.


def identity_mapper(record):
    # Emit a record that is already a key-value pair.
    key, value = record
    return [(key, value)]


def emit_one_mapper(record):
    # Emit a key with a value of one.
    return [(record, 1)]

# Added the Word Count Mapper
def word_count_mapper(record):
    # Convert a line of text into word-count key-value pairs.

    words = record.lower().split()

    return [(word, 1) for word in words]


# Added the PageRank Mapper
def pagerank_mapper(record):
    # Emit outgoing PageRank contributions for one node.

    node, neighbors, rank = record

    if not neighbors:
        return []

    contribution = rank / len(neighbors) # calculates how much PageRank each outgoing neighbor receives.

# Produces the intermediate key-value pairs.
    return [
        (neighbor, contribution) 
        for neighbor in neighbors
    ]


MAP_OPERATIONS = {
    "identity": identity_mapper,
    "emit_one": emit_one_mapper,
    "word_count": word_count_mapper,
    "pagerank": pagerank_mapper,
}


def execute_map(operation_name, record):
    # Execute a registered Map operation.

    if operation_name not in MAP_OPERATIONS:
        raise ValueError(
            f"Unknown Map operation: {operation_name}"
        )

    mapper = MAP_OPERATIONS[operation_name]
    return mapper(record)
