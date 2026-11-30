# tests/test_kmeans.py
#
# Checks every k-means variant against a sequential implementation, and that caching stops resending the points.

import contextlib
import io
import math
import unittest

from algorithms.kmeans import (
    cached_kmeans_iteration,
    generate_points,
    initialize_centroids,
    kmeans_iteration,
    run_baseline_kmeans,
    run_cached_iterative_kmeans,
    run_iterative_kmeans,
)
from framework.master import Master

VARIANTS = {
    "baseline": run_baseline_kmeans,
    "iterative": run_iterative_kmeans,
    "cached": run_cached_iterative_kmeans,
}

POINTS = generate_points(300, 4, seed=7)

def reference_kmeans(points, centroids):
    # Sequential k-means (Lloyd's algorithm), written without any framework code.
    # It stops once no point changes cluster, which is when the centers stop moving.
    while (True):
        clusters = [[] for _ in centroids]
        for (point) in points:
            distances = [math.dist(point, center) for (center) in centroids]
            clusters[distances.index(min(distances))].append(point)

        new_centroids = []
        for (cluster, center) in zip(clusters, centroids):
            if (cluster):
                new_centroids.append((sum(x for (x, _) in cluster) / len(cluster), sum(y for (_, y) in cluster) / len(cluster)))
            else:
                new_centroids.append(center)

        if (new_centroids == centroids):
            return centroids
        centroids = new_centroids

def run_quietly(variant, points, workers):
    with contextlib.redirect_stdout(io.StringIO()):
        return variant(points, 4, num_workers=workers, tolerance=1e-9)

class KMeansTest(unittest.TestCase):
    def test_variants_match_reference(self):
        # Every variant, at any worker count, must end at the same centers as a sequential run from the same start.
        expected = reference_kmeans(POINTS, initialize_centroids(POINTS, 4))

        for (name, variant) in VARIANTS.items():
            for (workers) in (1, 4):
                with self.subTest(variant=name, workers=workers):
                    result = run_quietly(variant, POINTS, workers)
                    self.assertTrue(result["converged"])
                    for (center, expected_center) in zip(result["centroids"], expected):
                        self.assertAlmostEqual(math.dist(center, expected_center), 0, delta=1e-9)

    def test_cache_leaves_only_the_centers_moving(self):
        # Once the workers keep their points, each iteration only sends out the centers and gets back
        # one partial sum per cluster from each worker, so ten times as many points shouldn't add traffic.
        uncached = {}
        cached = {}
        for (num_points) in (1000, 10000):
            points = generate_points(num_points, 4, seed=7)
            centroids = initialize_centroids(points, 4)

            master = Master(num_workers=2, count_bytes=True)
            master.start()
            try:
                master.reset_stats()
                kmeans_iteration(master, points, centroids)
                uncached[num_points] = master.stats["bytes_sent"] + master.stats["bytes_received"]

                master.initialize_record_cache(points)
                master.reset_stats()
                cached_kmeans_iteration(master, centroids)
                cached[num_points] = master.stats["bytes_sent"] + master.stats["bytes_received"]
            finally:
                master.shutdown()

        self.assertGreater(uncached[10000], 5 * uncached[1000])
        self.assertLess(cached[10000], 1.1 * cached[1000])
