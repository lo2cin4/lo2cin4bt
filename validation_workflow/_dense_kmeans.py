"""Dense unit-weight KMeans labels for the research selector.

The k-means++ and Lloyd procedures are adapted from scikit-learn 1.9.0.
Copyright (c) 2007-2026 The scikit-learn developers. All rights reserved.

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are met:

* Redistributions of source code must retain the above copyright notice,
  this list of conditions and the following disclaimer.
* Redistributions in binary form must reproduce the above copyright notice,
  this list of conditions and the following disclaimer in the documentation
  and/or other materials provided with the distribution.
* Neither the name of the copyright holder nor the names of its contributors
  may be used to endorse or promote products derived from this software
  without specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE
LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
POSSIBILITY OF SUCH DAMAGE.
"""
import numpy as np


def dense_kmeans_labels(values: np.ndarray, n_clusters: int, random_seed: int) -> np.ndarray:
    """Run the selector's float64, one-init, unit-weight k-means++ Lloyd path."""
    x = np.asarray(values, dtype=np.float64, order="C").copy()
    if x.ndim != 2 or not x.shape[0] or not x.shape[1] or not np.isfinite(x).all():
        raise ValueError("KMeans input must be a nonempty finite 2D array")
    n, d = x.shape
    if not isinstance(n_clusters, int) or not 1 <= n_clusters <= n:
        raise ValueError("KMeans cluster count must be between 1 and the sample count")
    tol = np.mean(np.var(x, axis=0)) * 1e-4
    x -= x.mean(axis=0)
    random = np.random.RandomState(random_seed)
    weights = np.ones(n, dtype=np.float64)
    norms = np.einsum("ij,ij->i", x, x)
    centers = np.empty((n_clusters, d), dtype=np.float64)
    centers[0] = x[random.choice(n, p=weights / weights.sum())]

    def squared_distances(c: np.ndarray) -> np.ndarray:
        a = np.einsum("ij,ij->i", c, c)[:, None]
        return np.maximum(a - 2 * c @ x.T + norms[None, :], 0)

    nearest = squared_distances(centers[:1])[0]
    potential = nearest @ weights
    for index in range(1, n_clusters):
        vals = random.uniform(size=2 + int(np.log(n_clusters))) * potential
        ids = np.clip(np.searchsorted(np.cumsum(weights * nearest), vals), None, n - 1)
        candidate_distances = np.minimum(nearest, squared_distances(x[ids]))
        totals = candidate_distances @ weights.reshape(-1, 1)
        chosen = int(np.argmin(totals))
        potential = totals[chosen]
        nearest = candidate_distances[chosen]
        centers[index] = x[ids[chosen]]

    old_labels = np.full(n, -1, dtype=np.int32)
    strict = False
    for _ in range(300):
        distances = np.einsum("ij,ij->i", centers, centers)[None, :] - 2 * x @ centers.T
        labels = np.argmin(distances, axis=1).astype(np.int32)
        sums = np.zeros_like(centers)
        counts = np.zeros(n_clusters, dtype=np.float64)
        for i, label in enumerate(labels):
            sums[label] += x[i]
            counts[label] += 1
        empty = np.where(counts == 0)[0]
        if empty.size:
            distances_to_old = ((x - centers[labels]) ** 2).sum(axis=1)
            if np.max(distances_to_old) != 0:
                far = np.argpartition(distances_to_old, -len(empty))[:-len(empty)-1:-1]
                for dest, index in zip(empty, far):
                    src = labels[index]
                    sums[src] -= x[index]
                    sums[dest] = x[index]
                    counts[dest] = 1
                    counts[src] -= 1
        largest = np.argmax(counts)
        for j in range(n_clusters):
            if counts[j] > 0:
                sums[j] *= 1.0 / counts[j]
            else:
                sums[j] = sums[largest]
        shift = ((centers - sums) ** 2).sum()
        centers = sums
        if np.array_equal(labels, old_labels):
            strict = True
            break
        if shift <= tol:
            break
        old_labels[:] = labels
    if not strict:
        labels = np.argmin(
            np.einsum("ij,ij->i", centers, centers)[None, :] - 2 * x @ centers.T, axis=1
        ).astype(np.int32)
    return labels
