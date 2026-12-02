# algorithms/graph_generator.py
#
# Implement the graph representation and generator

import random


# creates a small graph with four nodes.
def create_sample_graph():
    return {
        "A": ["B", "C"],
        "B": ["C"],
        "C": ["A"],
        "D": [],
    }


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


if (__name__ == "__main__"):
    sample_graph = create_sample_graph()

    print("=== Sample PageRank Graph ===")

    for node, neighbors in sample_graph.items():
        print(f"{node} -> {neighbors}")

    print("\nGraph valid:", validate_graph(sample_graph))

    random_graph = generate_random_graph(num_nodes=5, edge_probability=0.3, seed=42)

    print("\n=== Random Graph ===")

    for node, neighbors in random_graph.items():
        print(f"{node} -> {neighbors}")
