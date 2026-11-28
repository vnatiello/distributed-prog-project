
# Implement the graph representation and generator

# Graph utilities for our PageRank experiments.

import random

# creates a small graph with four nodes. it will be used to test PageRank calculations against expected results.
def create_sample_graph():
    # Return a small directed graph with four nodes for PageRank testing.

    return {
        "A": ["B", "C"],
        "B": ["C"],
        "C": ["A"],
        "D": [],
    }

# checks that the graph is not empty, that every node has a list of neighbors, and that every destination node exists in the graph.
def validate_graph(graph):
    # Validate a directed graph represented by an adjacency list.

    if not isinstance(graph, dict):
        raise ValueError("Graph must be a dictionary")

    if not graph:
        raise ValueError("Graph must contain at least one node")

    nodes = set(graph.keys())

    for node, neighbors in graph.items():
        if not isinstance(neighbors, list):
            raise ValueError(
                f"Neighbors of {node} must be a list"
            )

        for neighbor in neighbors:
            if neighbor not in nodes:
                raise ValueError(
                    f"Unknown destination node: {neighbor}"
                )

    return True

# creates larger directed graphs for later experiments. It accepts three parameters:
def generate_random_graph(
    num_nodes,
    edge_probability=0.2,
    seed=42,
):
    # Generate a reproducible directed random graph.
    if num_nodes < 1:
        raise ValueError("num_nodes must be positive")

    if not 0 <= edge_probability <= 1:
        raise ValueError(
            "edge_probability must be between 0 and 1"
        )

    rng = random.Random(seed)

    graph = {
        node: []
        for node in range(num_nodes)
    }

    for source in graph:
        for destination in graph:
            if source == destination:
                continue

            if rng.random() < edge_probability:
                graph[source].append(destination)

    return graph


if __name__ == "__main__":
    sample_graph = create_sample_graph()

    print("=== Sample PageRank Graph ===")

    for node, neighbors in sample_graph.items():
        print(f"{node} -> {neighbors}")

    print("\nGraph valid:", validate_graph(sample_graph))

    random_graph = generate_random_graph(
        num_nodes=5,
        edge_probability=0.3,
        seed=42,
    )

    print("\n=== Random Graph ===")

    for node, neighbors in random_graph.items():
        print(f"{node} -> {neighbors}")
