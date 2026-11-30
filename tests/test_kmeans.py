# tests/test_kmeans.py
#
# Checks every k-means variant against a sequential implementation.

import contextlib
import io
import math
import unittest

from algorithms.kmeans import (
    generate_points,
    initialize_centroids,
    run_baseline_kmeans,
    run_cached_iterative_kmeans,
    run_iterative_kmeans,
)

VARIANTS = {
    "baseline": run_baseline_kmeans,
    "iterative": run_iterative_kmeans,
    "cached": run_cached_iterative_kmeans,
}

POINTS = generate_points(300, 4, seed=7)


def reference_kmeans(points, centroids):
    # Sequential k-means written without any framework code.

    while (True):
        clusters = [[] for _ in centroids]
        for point in points:
            distances = [math.dist(point, center) for center in centroids]
            clusters[distances.index(min(distances))].append(point)

        new_centroids = []
        for cluster, center in zip(clusters, centroids):
            if (cluster):
                new_centroids.append((sum(x for x, _ in cluster) / len(cluster), sum(y for _, y in cluster) / len(cluster)))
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

        for name, variant in VARIANTS.items():
            for workers in (1, 4):
                with self.subTest(variant=name, workers=workers):
                    result = run_quietly(variant, POINTS, workers)
                    self.assertTrue(result["converged"])
                    for center, expected_center in zip(result["centroids"], expected):
                        self.assertAlmostEqual(math.dist(center, expected_center), 0, delta=1e-9)
