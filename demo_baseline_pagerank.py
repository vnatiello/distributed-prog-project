
"""Demonstrate repeated baseline PageRank execution."""

from algorithms.graph_generator import create_sample_graph
from algorithms.pagerank import run_baseline_pagerank


def main():
    graph = create_sample_graph()

    print("=== Baseline PageRank: Traditional MapReduce ===")
    print("\nGraph:")

    for node, neighbors in graph.items():
        print(f"{node} -> {neighbors}")

    print("\nStarting PageRank iterations...\n")

    result = run_baseline_pagerank(
        graph=graph,
        num_workers=4,
        damping_factor=0.85,
        tolerance=1e-6,
        max_iterations=100,
    )

    print("\n=== Final PageRank Results ===")

    for node, rank in sorted(result["ranks"].items()):
        print(f"{node}: {rank:.8f}")

    print(f"\nIterations completed: {result['iterations']}")
    print(f"Converged: {result['converged']}")
    print(f"Final error: {result['final_error']:.10f}")
    print(f"Total rank: {sum(result['ranks'].values()):.10f}")


if __name__ == "__main__":
    main()
