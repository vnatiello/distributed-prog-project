# algorithms/graph_generator.py
#
# Implement the graph representation and generator

import random


# checks that every destination node exists in the graph.
def validate_graph(graph):
    nodes = set(graph.keys())

    for node, neighbors in graph.items():
        for neighbor in neighbors:
            if (neighbor not in nodes):
                raise ValueError(f"Unknown destination node: {neighbor}")

    return True


# creates larger directed graphs for later experiments.
def generate_random_graph(num_nodes, edge_probability=0.2, seed=42):
    rng = random.Random(seed)
    graph = {node: [] for node in range(num_nodes)}

    for source in graph:
        for destination in graph:
            if (source == destination):
                continue

            if (rng.random() < edge_probability):
                graph[source].append(destination)

    return graph
