# algorithms/kmeans.py
#
# k-means clustering with the MapReduce framework, in three variants:
#    1. Baseline - chains independent MapReduce jobs with fresh workers every iteration
#    2. Iterative - keeps the same set of workers alive for the whole run
#    3. Cached - similar to Iterative except each worker also keeps its points, so only the centers are sent

import math
import random

from extensions.iterative_mapreduce import IterativeMapReduce
from framework.master import Master


def generate_points(
    num_points,
    num_clusters,
    spread=5.0,
    seed=42,
):
    # Generate reproducible 2-D points scattered around num_clusters random centers in a 100 x 100 square.

    if (num_points < 1):
        raise ValueError("num_points must be positive")

    if (num_clusters < 1):
        raise ValueError("num_clusters must be positive")

    rng = random.Random(seed)
    centers = [(rng.uniform(0, 100), rng.uniform(0, 100)) for _ in range(num_clusters)]
    points = []

    for index in range(num_points):
        x, y = centers[index % num_clusters]
        points.append((rng.gauss(x, spread), rng.gauss(y, spread)))

    return points


def initialize_centroids(points, num_clusters):
    # Start from the first num_clusters points.

    if (not 1 <= num_clusters <= len(points)):
        raise ValueError("num_clusters must be between 1 and the number of points")

    initial_centroids = list(points[:num_clusters])

    return initial_centroids


def update_centroids(centroids, totals):
    # Each new center is the mean of the points assigned to it. A center with no points stays where it is.

    new_centroids = list(centroids)

    for index, (total, count) in totals.items():
        new_centroids[index] = tuple(coordinate / count for coordinate in total)

    return new_centroids


def calculate_movement(old_centroids, new_centroids):
    # Calculate how far the furthest-moving center moved.

    if (len(old_centroids) != len(new_centroids)):
        raise ValueError("Old and new centers must match")

    movement = max(math.dist(old, new) for old, new in zip(old_centroids, new_centroids))

    return movement


def kmeans_iteration(
    master,
    points,
    centroids,
):
    # Execute one k-means iteration using traditional MapReduce.

    # STEP 1: Key every point by its position and pair it with the current centers, so the mapper can find
    # the nearest one.
    records = [(index, (point, centroids)) for index, point in enumerate(points)]

    # STEP 2: Execute one traditional MapReduce job.
    totals = master.run_mapreduce(input_data=records, map_operation="kmeans", reduce_operation="kmeans")

    # STEP 3: Calculate the updated centers.
    new_centroids = update_centroids(centroids=centroids, totals=totals)

    return new_centroids


def run_baseline_kmeans(
    points,
    num_clusters,
    num_workers=4,
    tolerance=1e-6,
    max_iterations=100,
    count_bytes=False,
):
    # Run k-means using repeated traditional MapReduce jobs.

    if (num_workers < 1):
        raise ValueError("num_workers must be positive")

    if (tolerance <= 0):
        raise ValueError("tolerance must be positive")

    if (max_iterations < 1):
        raise ValueError("max_iterations must be positive")

    centroids = initialize_centroids(points, num_clusters)

    convergence_history = []
    converged = False
    iterations_completed = 0
    iteration_stats = []

    for iteration in range(1, max_iterations + 1):
        # Each iteration is an independent MapReduce job, so it starts and stops its own workers.
        master = Master(num_workers=num_workers, count_bytes=count_bytes)

        try:
            master.start()
            new_centroids = kmeans_iteration(master=master, points=points, centroids=centroids)
            iteration_stats.append(master.take_stats())

        finally:
            master.shutdown()

        difference = calculate_movement(centroids, new_centroids)
        convergence_history.append(difference)
        centroids = new_centroids
        iterations_completed = iteration

        print(
            f"Iteration {iteration:3d} | "
            f"Convergence error: {difference:.10f}"
        )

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


def run_iterative_kmeans(
    points,
    num_clusters,
    num_workers=4,
    tolerance=1e-6,
    max_iterations=100,
    count_bytes=False,
):
    # Run k-means using the Iterative MapReduce extension.

    initial_centroids = initialize_centroids(points, num_clusters)
    controller = IterativeMapReduce(max_iterations=max_iterations, tolerance=tolerance)
    master = Master(num_workers=num_workers, count_bytes=count_bytes)
    iteration_stats = []

    def kmeans_step(current_centroids):
        # Execute one traditional MapReduce k-means job.
        new_centroids = kmeans_iteration(master=master, points=points, centroids=current_centroids)
        iteration_stats.append(master.take_stats())

        return new_centroids

    try:
        # Start workers once and reuse them across iterations.
        master.start()

        # Let the extension control repeated execution.
        result = controller.run(initial_state=initial_centroids, iteration_fn=kmeans_step, convergence_fn=calculate_movement)

    finally:
        # Always shut down the worker processes.
        master.shutdown()

    # Return the same result format as baseline k-means.
    return {
        "centroids": result["state"],
        "iterations": result["iterations"],
        "converged": result["converged"],
        "final_error": result["final_error"],
        "convergence_history": result["convergence_history"],
        "iteration_stats": iteration_stats,
    }


def cached_kmeans_iteration(
    master,
    centroids,
):
    # Execute one k-means iteration using the points cached on the workers.

    # Execute MapReduce without resending the points, only the current centers.
    totals = master.run_cached_records_mapreduce(broadcast=centroids, map_operation="kmeans", reduce_operation="kmeans")

    # Calculate the updated centers.
    new_centroids = update_centroids(centroids=centroids, totals=totals)

    return new_centroids


def run_cached_iterative_kmeans(
    points,
    num_clusters,
    num_workers=4,
    tolerance=1e-6,
    max_iterations=100,
    count_bytes=False,
):
    # Run iterative k-means using worker-local caching of the points.

    initial_centroids = initialize_centroids(points, num_clusters)
    controller = IterativeMapReduce(max_iterations=max_iterations, tolerance=tolerance)
    master = Master(num_workers=num_workers, count_bytes=count_bytes)

    try:
        master.start()

        # Cache the points once before iterations begin.
        master.initialize_record_cache(list(enumerate(points)))
        setup_stats = master.take_stats()
        iteration_stats = []

        def iteration_fn(current_centroids):
            new_centroids = cached_kmeans_iteration(master=master, centroids=current_centroids)
            iteration_stats.append(master.take_stats())

            return new_centroids

        result = controller.run(initial_state=initial_centroids, iteration_fn=iteration_fn, convergence_fn=calculate_movement)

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
