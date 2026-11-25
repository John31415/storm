from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
from sklearn.cluster import KMeans
from sklearn.metrics import silhouette_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from storm.ml.common import TrainingResult

DEFAULT_FEATURES = [
    "danceability",
    "energy",
    "loudness",
    "speechiness",
    "acousticness",
    "instrumentalness",
    "liveness",
    "valence",
    "tempo",
]
_ALLOWED_PARAMS = {"n_clusters", "n_init", "random_state", "features"}
_MIN_ROWS = 20
_SILHOUETTE_SAMPLE = 10_000


def train_kmeans(
    df: pd.DataFrame, target: str | None, params: dict[str, Any]
) -> TrainingResult:
    if target is not None:
        raise ValueError("kmeans no usa columna objetivo (target)")
    unknown = set(params) - _ALLOWED_PARAMS
    if unknown:
        raise ValueError(f"Parámetros no soportados: {sorted(unknown)}")

    n_clusters = int(params.get("n_clusters", 5))
    if not 2 <= n_clusters <= 50:
        raise ValueError("n_clusters debe estar entre 2 y 50")
    n_init = int(params.get("n_init", 10))
    if n_init < 1:
        raise ValueError("n_init debe ser >= 1")
    random_state = int(params.get("random_state", 42))

    features = params.get("features", DEFAULT_FEATURES)
    if (
        not isinstance(features, list)
        or not features
        or not all(isinstance(f, str) and f for f in features)
    ):
        raise ValueError("features debe ser una lista no vacía de nombres de columna")
    missing = [f for f in features if f not in df.columns]
    if missing:
        raise ValueError(f"Faltan columnas: {missing}")

    numeric = df[features].apply(pd.to_numeric, errors="coerce")
    clean = numeric.dropna()
    if len(clean) < max(_MIN_ROWS, n_clusters + 1):
        raise ValueError(f"Filas utilizables insuficientes: {len(clean)}")

    model = Pipeline(
        [
            ("scaler", StandardScaler()),
            (
                "kmeans",
                KMeans(n_clusters=n_clusters, n_init=n_init, random_state=random_state),
            ),
        ]
    )
    model.fit(clean)
    labels = model.named_steps["kmeans"].labels_

    sample = _SILHOUETTE_SAMPLE if len(clean) > _SILHOUETTE_SAMPLE else None
    silhouette = None
    if len(set(labels)) >= 2:
        silhouette = float(
            silhouette_score(
                model[:-1].transform(clean),
                labels,
                sample_size=sample,
                random_state=random_state,
            )
        )

    metrics = {
        "inertia": float(model.named_steps["kmeans"].inertia_),
        "silhouette": silhouette,
        "silhouette_sample_size": int(sample or len(clean)),
        "n_samples": int(len(clean)),
        "rows_dropped": int(len(df) - len(clean)),
        "n_clusters": n_clusters,
        "cluster_sizes": [int(c) for c in np.bincount(labels, minlength=n_clusters)],
        "features": list(features),
    }
    bundle = {"model": model, "features": list(features), "target": None}
    return TrainingResult(bundle=bundle, metrics=metrics)
