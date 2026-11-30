# baseline/mapper.py
#
# Reusable Map operations for the baseline MapReduce engine.

import math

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
def pagerank_cached_mapper(record):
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


def pagerank_mapper(record):
    # Same as pagerank_cached_mapper, but also emits the node's own links so that they reach the next iteration.
    # The cached job doesn't need this, because each worker already keeps its nodes' links.

    node, neighbors, rank = record

    pairs = [(node, (neighbors, 0.0))]

    for neighbor, contribution in pagerank_cached_mapper(record):
        pairs.append((neighbor, (None, contribution)))

    return pairs


def kmeans_mapper(record):
    # Assign one point to its nearest center. The output value is (point, 1) so that the reducer can add up
    # both the points and how many there were.

    point, centers = record

    nearest = min(
        range(len(centers)),
        key=lambda index: math.dist(point, centers[index]),
    )

    return [(nearest, (point, 1))]


MAP_OPERATIONS = {
    "identity": identity_mapper,
    "emit_one": emit_one_mapper,
    "word_count": word_count_mapper,
    "pagerank": pagerank_mapper,
    "pagerank_cached": pagerank_cached_mapper,
    "kmeans": kmeans_mapper,
}


def execute_map(operation_name, record):
    # Execute a registered Map operation.

    if operation_name not in MAP_OPERATIONS:
        raise ValueError(
            f"Unknown Map operation: {operation_name}"
        )

    mapper = MAP_OPERATIONS[operation_name]
    return mapper(record)
