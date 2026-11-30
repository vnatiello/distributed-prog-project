# baseline/mapper.py
#
# Reusable Map operations for the baseline MapReduce engine.

import math


def identity_mapper(key, value):
    # Emit the input pair unchanged.
    return [(key, value)]


def emit_one_mapper(key, value):
    # Emit the value as a key with a value of one.
    return [(value, 1)]


def word_count_mapper(key, value):
    # Convert a line of text into word-count key-value pairs.

    words = value.lower().split()

    return [(word, 1) for word in words]


def pagerank_cached_mapper(key, value):
    # Emit outgoing PageRank contributions for one node.

    neighbors, rank = value

    if not neighbors:
        return []

    contribution = rank / len(neighbors) # calculates how much PageRank each outgoing neighbor receives.

    # Produces the intermediate key-value pairs.
    return [(neighbor, contribution) for neighbor in neighbors]


def pagerank_mapper(key, value):
    # Same as pagerank_cached_mapper, but also emits the node's own links so that they reach the next iteration.
    # The cached job doesn't need this, because each worker already keeps its nodes' links.

    neighbors, rank = value

    pairs = [(key, (neighbors, 0.0))]

    for neighbor, contribution in pagerank_cached_mapper(key, value):
        pairs.append((neighbor, (None, contribution)))

    return pairs


def kmeans_mapper(key, value):
    # Assign one point to its nearest center. The output value is (point, 1) so that the reducer can add up
    # both the points and how many there were.

    point, centers = value

    def distance_to_center(index):
        # Calculate how far the point is from the center at this index.
        return math.dist(point, centers[index])

    nearest = min(range(len(centers)), key=distance_to_center)

    return [(nearest, (point, 1))]


MAP_OPERATIONS = {
    "identity": identity_mapper,
    "emit_one": emit_one_mapper,
    "word_count": word_count_mapper,
    "pagerank": pagerank_mapper,
    "pagerank_cached": pagerank_cached_mapper,
    "kmeans": kmeans_mapper,
}


def execute_map(operation_name, key, value):
    # Execute a registered Map operation.

    if operation_name not in MAP_OPERATIONS:
        raise ValueError(
            f"Unknown Map operation: {operation_name}"
        )

    mapper = MAP_OPERATIONS[operation_name]

    return mapper(key, value)
