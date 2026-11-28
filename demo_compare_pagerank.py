
"""Compare baseline and iterative PageRank correctness."""

from algorithms.graph_generator import (
    create_sample_graph,
    generate_random_graph,
)
from experiments.compare_pagerank import compare_pagerank


def main():
    graphs = {
        "Sample graph": create_sample_graph(),

        "Directed cycle": {
            "A": ["B"],
            "B": ["C"],
            "C": ["A"],
        },

        "Star graph": {
            "A": ["B", "C", "D", "E"],
            "B": [],
            "C": [],
            "D": [],
            "E": [],
        },

        "All-dangling graph": {
            "A": [],
            "B": [],
            "C": [],
            "D": [],
        },

        "Single-node graph": {
            "A": [],
        },

        "Random graph (20 nodes)": generate_random_graph(
            num_nodes=20,
            edge_probability=0.2,
            seed=42,
        ),
    }

    print("=== PageRank Correctness Comparison ===")

    for graph_name, graph in graphs.items():
        print(f"\nGraph: {graph_name}")

        result = compare_pagerank(
            graph=graph,
            num_workers=4,
            damping_factor=0.85,
            tolerance=1e-6,
            max_iterations=100,
        )

        print(f"Correctness passed: {result['passed']}")
        print(
            "Maximum rank difference:",
            f"{result['max_rank_difference']:.12e}",
        )
        print(
            "Maximum history difference:",
            f"{result['max_history_difference']:.12e}",
        )
        print(
            "Baseline iterations:",
            result["baseline"]["iterations"],
        )
        print(
            "Extended iterations:",
            result["extended"]["iterations"],
        )
        print(
            "Rank conservation:",
            result["rank_conservation"],
        )

        if not result["passed"]:
            raise AssertionError(
                f"Correctness comparison failed: {graph_name}"
            )

    print("\nAll PageRank correctness comparisons passed.")


if __name__ == "__main__":
    main()
