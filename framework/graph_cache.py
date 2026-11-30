# This Create a worker-local cache helper

"""Worker-local storage for static graph topology."""

from baseline.mapper import execute_map


class WorkerGraphCache:
    # Store and reuse graph adjacency lists inside one worker.

    def __init__(self):
        self.graph = {}

    def load(self, graph_partition):
        # Replace the cache with a graph partition.

        if not isinstance(graph_partition, dict):
            raise ValueError(
                "Graph partition must be a dictionary"
            )

        new_graph = {}

        for node, neighbors in graph_partition.items():
            if not isinstance(neighbors, list):
                raise ValueError(
                    "Each adjacency list must be a list"
                )

            new_graph[node] = list(neighbors)

        self.graph = new_graph

        return len(self.graph)

    def map_cached(self, operation, node, rank):
        # Execute a Map operation using cached adjacency data.

        if node not in self.graph:
            raise KeyError(
                f"Node {node!r} is not present in the worker cache"
            )

        if operation != "pagerank_cached":
            raise ValueError(
                f"Unsupported cached Map operation: {operation}"
            )

        neighbors = self.graph[node]

        record = (node, neighbors, rank)

        return execute_map(operation, record)

    def clear(self):
        # Remove all cached graph data.

        self.graph.clear()

    def size(self):
        # Return the number of cached nodes.

        return len(self.graph)
