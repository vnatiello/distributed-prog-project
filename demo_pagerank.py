# Create a demonstration program

# this is a small script that starts the master, executes one PageRank iteration, and prints the results.


"""Demonstrate one PageRank iteration using traditional MapReduce."""

import os

from algorithms.graph_generator import create_sample_graph
from algorithms.pagerank import (
    initialize_pagerank,
    pagerank_iteration,
)
from framework.master import Master


def main():
    graph = create_sample_graph()

    ranks = initialize_pagerank(graph)

    print("=== Baseline PageRank Demonstration ===")

    print("\nInitial PageRank scores:")

    for node, rank in sorted(ranks.items()):
        print(f"{node}: {rank:.6f}")

    master = Master(num_workers=4)

    try:
        master.start()

        print("\nExecuting one MapReduce PageRank iteration...")

        new_ranks = pagerank_iteration(
            master=master,
            graph=graph,
            ranks=ranks,
            damping_factor=0.85,
        )

        print("\nUpdated PageRank scores:")

        for node, rank in sorted(new_ranks.items()):
            print(f"{node}: {rank:.6f}")

        print(f"\nTotal PageRank: {sum(new_ranks.values()):.6f}")

        worker_pids = [process.pid for process in master.workers]

        print("\nWorker process IDs:", worker_pids)

        assert len(worker_pids) == 4
        assert len(set(worker_pids)) == 4
        assert os.getpid() not in worker_pids

    finally:
        master.shutdown()

    print("\nPageRank demonstration completed.")


if __name__ == "__main__":
    main()
