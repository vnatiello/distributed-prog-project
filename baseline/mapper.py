# baseline/mapper.py
#
# Map functions the workers can run, looked up by name

import math


def identity_mapper(key, value):
    return [(key, value)]


def emit_one_mapper(key, value):
    # Emit the value as the key with a count of 1
    return [(value, 1)]


# Added the Word Count Mapper
def word_count_mapper(key, value):
    # Split a line of text into words and emit each word with a count of 1

    words = value.lower().split()

    return [(word, 1) for word in words]


def pagerank_cached_mapper(key, value):
    # Split the node's rank evenly between the nodes it links to

    neighbors, rank = value

    if (not neighbors):
        return []

    contribution = rank / len(neighbors) # calculates how much PageRank each outgoing neighbor receives.

    # Produces the intermediate key-value pairs.
    return [(neighbor, contribution) for neighbor in neighbors]


def pagerank_mapper(key, value):
    # Same as pagerank_cached_mapper, except the node's own links get emitted too
    # so the next iteration has them. The cached version skips this since each
    # worker already holds onto its nodes' links

    neighbors, rank = value
    pairs = [(key, (neighbors, 0.0))]

    for neighbor, contribution in pagerank_cached_mapper(key, value):
        pairs.append((neighbor, (None, contribution)))

    return pairs


def kmeans_mapper(key, value):
    # Find the nearest center to the point. The output value is (point, 1), which
    # lets the reducer add up the points and count them at the same time

    point, centers = value

    def distance_to_center(index):
        # Calculate how far the point is from the center at this index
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
    if (operation_name not in MAP_OPERATIONS):
        raise ValueError(f"Unknown Map operation: {operation_name}")

    mapper = MAP_OPERATIONS[operation_name]

    return mapper(key, value)
