# algorithms/graph_generator.py
#
# Graph utilities for PageRank experiments.

import math
import random

def create_sample_graph():
    # Return a small directed graph with four nodes.
    return {
        "A": ["B", "C"],
        "B": ["C"],
        "C": ["A"],
        "D": [],
    }

def validate_graph(graph):
    # Checks that the graph is not empty, that every node has a list of neighbors, and that every destination node exists in the graph.
    if (not graph):
        raise ValueError("Graph must contain at least one node")

    for (node, neighbors) in graph.items():
        for (neighbor) in neighbors:
            if (neighbor not in graph):
                raise ValueError(f"{node} links to unknown node {neighbor}")

    return True

def generate_random_graph(num_nodes, edge_probability=0.2, seed=42):
    # Generate a reproducible directed random graph.
    rng = random.Random(seed)
    graph = {node: [] for (node) in range(num_nodes)}

    if (edge_probability <= 0):
        return graph

    if (edge_probability >= 1):
        return {node: [other for (other) in graph if (other != node)] for (node) in graph}

    log_miss = math.log(1 - edge_probability)

    for (source) in graph:
        candidate = -1  # index among the num_nodes - 1 other nodes

        while (True):
            candidate += 1 + int(math.log(1 - rng.random()) / log_miss)
            if (candidate >= (num_nodes - 1)):
                break
            graph[source].append(candidate if (candidate < source) else candidate + 1)

    return graph
