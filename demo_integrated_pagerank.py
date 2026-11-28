
# This script runs cached iterative PageRank and our new integrated PageRank on the same graph, compares their results, and reports the number of All-Reduce rounds.
#
# Demonstrate integrated PageRank.

from time import perf_counter

from algorithms.graph_generator import (
    create_sample_graph,
)

from algorithms.pagerank import (
    run_cached_iterative_pagerank,
)

from algorithms.integrated_pagerank import (
    run_integrated_pagerank,
)


def print_results(name, result):
    print("\n" + "-" * 60)
    print(name)
    print("-" * 60)

    print(f"Iterations: {result['iterations']}")
    print(f"Converged: {result['converged']}")
    print(f"Final error: {result['final_error']:.10f}")

    print("\nFinal PageRank scores:")

    for node, rank in sorted(result["ranks"].items()):
        print(f"  {node}: {rank:.10f}")

    print(
        f"\nRank sum: "
        f"{sum(result['ranks'].values()):.10f}"
    )


def main():
    print("=" * 60)
    print("EXTENDED MAPREDUCE FRAMEWORK")
    print("STEP 8: INTEGRATED PAGERANK")
    print("=" * 60)

    graph = create_sample_graph()

    print("\nInput graph:")

    for node, neighbors in graph.items():
        print(f"  {node} -> {neighbors}")

    # --------------------------------------------
    # BASELINE FOR THIS COMPARISON:
    # CACHED ITERATIVE PAGERANK
    # --------------------------------------------

    print("\nRunning cached iterative PageRank...")

    start = perf_counter()

    cached = run_cached_iterative_pagerank(
        graph,
        num_workers=4,
        damping_factor=0.85,
        tolerance=1e-6,
        max_iterations=100,
    )

    cached_time = perf_counter() - start

    print_results(
        "CACHED ITERATIVE PAGERANK",
        cached,
    )

    # --------------------------------------------
    # INTEGRATED PAGERANK
    # --------------------------------------------

    print("\nRunning integrated PageRank...")

    integrated = run_integrated_pagerank(
        graph,
        num_workers=4,
        damping_factor=0.85,
        tolerance=1e-6,
        max_iterations=100,
    )

    print_results(
        "INTEGRATED PAGERANK WITH ALL-REDUCE",
        integrated,
    )

    # --------------------------------------------
    # CORRECTNESS COMPARISON
    # --------------------------------------------

    print("\n" + "=" * 60)
    print("CORRECTNESS COMPARISON")
    print("=" * 60)

    max_difference = max(
        abs(
            cached["ranks"][node]
            - integrated["ranks"][node]
        )
        for node in graph
    )

    print(
        f"Maximum rank difference: "
        f"{max_difference:.12f}"
    )

    print(
        f"Iteration counts match: "
        f"{cached['iterations'] == integrated['iterations']}"
    )

    print(
        f"All-Reduce rounds: "
        f"{integrated['allreduce_rounds']}"
    )

    print("\n" + "=" * 60)
    print("EXECUTION TIME COMPARISON")
    print("=" * 60)

    print(
        f"Cached iterative PageRank: "
        f"{cached_time:.6f} seconds"
    )

    print(
        f"Integrated PageRank: "
        f"{integrated['elapsed_time']:.6f} seconds"
    )

    print("\n" + "=" * 60)

    if max_difference < 1e-6:
        print("RESULT: PAGE RANK VALUES MATCH")
    else:
        print("RESULT: PAGE RANK VALUES DIFFER")

    print("=" * 60)


if __name__ == "__main__":
    main()
