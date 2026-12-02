# framework/graph_cache.py
#
# This Create a worker-local cache helper

from baseline.mapper import execute_map


class WorkerGraphCache:
    # Holds the adjacency lists for the nodes assigned to one worker

    def __init__(self):
        self.graph = {}

    def load(self, graph_partition):
        # Replace whatever is cached with the new partition

        new_graph = {}

        for node, neighbors in graph_partition.items():
            new_graph[node] = list(neighbors)

        self.graph = new_graph

        return len(self.graph)

    def map_cached(self, operation, node, rank):
        neighbors = self.graph[node]

        return execute_map(operation, node, (neighbors, rank))

    def clear(self):
        self.graph.clear()

    def size(self):
        return len(self.graph)
