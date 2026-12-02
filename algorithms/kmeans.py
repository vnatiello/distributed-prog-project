# algorithms/kmeans.py
#
# k-means clustering on the MapReduce framework. There are three versions:
#    1. Baseline - runs a separate MapReduce job with new workers every iteration
#    2. Iterative - keeps the same workers alive for the whole run
#    3. Cached - same as Iterative, but each worker also holds onto its points
#       and only the centers get sent each iteration

import math
import random

from extensions.iterative_mapreduce import IterativeMapReduce
from framework.master import Master


def generate_points(num_points, num_clusters, spread=5.0, seed=42):

    rng = random.Random(seed)
    
    # Generate points scattered around random centers in a 100 x 100 square.
    centers = [(rng.uniform(0, 100), rng.uniform(0, 100)) for _ in range(num_clusters)]
    points = []

    for index in range(num_points):
        x, y = centers[index % num_clusters]
        points.append((rng.gauss(x, spread), rng.gauss(y, spread)))

    return points


def initialize_centroids(points, num_clusters):

    # First check that we have enough points for the number of clusters
    if (not (1 <= num_clusters <= len(points))):
        raise ValueError("num_clusters must be between 1 and the number of points")

    # Use the first num_clusters points as the starting centers
    initial_centroids = list(points[:num_clusters])

    return initial_centroids


def update_centroids(centroids, totals):

    new_centroids = list(centroids)

    # Move each center to the mean of the points assigned to it. If a center
    # has no points, do nothing
    for index, (total, count) in totals.items():
        new_centroids[index] = tuple(coordinate / count for coordinate in total)

    return new_centroids


def calculate_movement(old_centroids, new_centroids):

    # Find the largest distance any center moved
    movement = max(math.dist(old, new) for old, new in zip(old_centroids, new_centroids))

    return movement


def kmeans_iteration(master, points, centroids):

    # First key each point by its index and attach the current centers. The
    # mapper needs them to find the nearest center
    records = [(index, (point, centroids)) for index, point in enumerate(points)]

    # Next run one traditional MapReduce job
    totals = master.run_mapreduce(input_data=records, map_operation="kmeans", reduce_operation="kmeans")

    # Last calculate the new centers
    new_centroids = update_centroids(centroids, totals)

    return new_centroids


def run_baseline_kmeans(points, num_clusters, num_workers=4, tolerance=1e-6, max_iterations=100, count_bytes=False):

    centroids = initialize_centroids(points, num_clusters)
    convergence_history = []
    converged = False
    iterations_completed = 0
    iteration_stats = []

    for iteration in range(1, max_iterations + 1):
        # Every iteration is its own MapReduce job and starts and stops its own workers
        master = Master(num_workers, count_bytes=count_bytes)

        try:
            master.start()
            new_centroids = kmeans_iteration(master, points, centroids)
            iteration_stats.append(master.take_stats())

        finally:
            master.shutdown()

        difference = calculate_movement(centroids, new_centroids)
        convergence_history.append(difference)
        centroids = new_centroids
        iterations_completed = iteration

        print(f"Iteration {iteration:3d} | Convergence error: {difference:.10f}")

        if (difference < tolerance):
            converged = True
            break

    return {
        "centroids": centroids,
        "iterations": iterations_completed,
        "converged": converged,
        "final_error": convergence_history[-1],
        "convergence_history": convergence_history,
        "iteration_stats": iteration_stats,
    }


def run_iterative_kmeans(points, num_clusters, num_workers=4, tolerance=1e-6, max_iterations=100, count_bytes=False):

    initial_centroids = initialize_centroids(points, num_clusters)
    controller = IterativeMapReduce(max_iterations, tolerance)
    master = Master(num_workers, count_bytes=count_bytes)
    iteration_stats = []

    def kmeans_step(current_centroids):
        new_centroids = kmeans_iteration(master, points, current_centroids)
        iteration_stats.append(master.take_stats())

        return new_centroids

    try:
        # Start the workers once and reuse them for every iteration
        master.start()

        # Let the iterative extension repeat the step until it converges
        result = controller.run(initial_centroids, kmeans_step, calculate_movement)

    finally:
        master.shutdown()

    return {
        "centroids": result["state"],
        "iterations": result["iterations"],
        "converged": result["converged"],
        "final_error": result["final_error"],
        "convergence_history": result["convergence_history"],
        "iteration_stats": iteration_stats,
    }


def run_cached_iterative_kmeans(
    points,
    num_clusters,
    num_workers=4,
    tolerance=1e-6,
    max_iterations=100,
    count_bytes=False,
):

    initial_centroids = initialize_centroids(points, num_clusters)
    controller = IterativeMapReduce(max_iterations, tolerance)
    master = Master(num_workers, count_bytes=count_bytes)

    try:
        master.start()

        # Send the points to the workers once before the first iteration
        master.initialize_record_cache(list(enumerate(points)))
        setup_stats = master.take_stats()
        iteration_stats = []

        def iteration_fn(current_centroids):
            # Only send the current centers since the workers already have the points
            totals = master.run_cached_records_mapreduce(
                broadcast=current_centroids,
                map_operation="kmeans",
                reduce_operation="kmeans",
            )

            new_centroids = update_centroids(current_centroids, totals)
            iteration_stats.append(master.take_stats())

            return new_centroids

        result = controller.run(initial_centroids, iteration_fn, calculate_movement)

        return {
            "centroids": result["state"],
            "iterations": result["iterations"],
            "converged": result["converged"],
            "final_error": result["final_error"],
            "convergence_history": result["convergence_history"],
            "iteration_stats": iteration_stats,
            "setup_stats": setup_stats,
        }

    finally:
        master.shutdown()
