# tests/test_kmeans.py
#
# Check every k-means version against a sequential implementation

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


class KMeansTest(unittest.TestCase):
    def test_variants_match_reference(self):
        # Every version should end up at the same centers as a sequential run from
        # the same starting points, no matter how many workers there are

        # Sequential k-means that doesn't use any framework code
        expected = initialize_centroids(POINTS, 4)

        while (True):
            clusters = [[] for _ in expected]
            for point in POINTS:
                distances = [math.dist(point, center) for center in expected]
                clusters[distances.index(min(distances))].append(point)

            new_centroids = []
            for cluster, center in zip(clusters, expected):
                if (cluster):
                    new_centroids.append((
                        sum(x for x, _ in cluster) / len(cluster),
                        sum(y for _, y in cluster) / len(cluster),
                    ))
                else:
                    new_centroids.append(center)

            if (new_centroids == expected):
                break
            expected = new_centroids

        for name, variant in VARIANTS.items():
            for workers in (1, 4):
                with self.subTest(variant=name, workers=workers):
                    with contextlib.redirect_stdout(io.StringIO()):
                        result = variant(POINTS, 4, num_workers=workers, tolerance=1e-9)

                    self.assertTrue(result["converged"])
                    for center, expected_center in zip(result["centroids"], expected):
                        self.assertAlmostEqual(math.dist(center, expected_center), 0, delta=1e-9)
