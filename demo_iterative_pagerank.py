
# Demonstrate PageRank using the Iterative MapReduce extension.

from algorithms.graph_generator import create_sample_graph
from algorithms.pagerank import run_iterative_pagerank


def main():
    graph = create_sample_graph()

    print("=== Iterative MapReduce PageRank ===")

    print("\nGraph:")
    for node, neighbors in graph.items():
        print(f"{node} -> {neighbors}")

    print("\nRunning PageRank using the iterative extension...")

    result = run_iterative_pagerank(
        graph=graph,
        num_workers=4,
        damping_factor=0.85,
        tolerance=1e-6,
        max_iterations=100,
    )

    print("\n=== Final PageRank Scores ===")

    for node, rank in sorted(result["ranks"].items()):
        print(f"{node}: {rank:.8f}")

    print(f"\nIterations: {result['iterations']}")
    print(f"Converged: {result['converged']}")
    print(f"Final error: {result['final_error']:.10f}")
    print(f"Total rank: {sum(result['ranks'].values()):.10f}")

    print("\n=== Convergence History ===")

    for iteration, error in enumerate(
        result["convergence_history"], start=1
    ):
        print(f"Iteration {iteration:3d}: error = {error:.10f}")


if __name__ == "__main__":
    main()
