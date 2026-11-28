from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
from sklearn.cluster import KMeans
from sklearn.metrics import silhouette_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from storm.ml.common import TrainingResult
from storm.domain.job import Algorithm
from storm.domain.job_params import validate_params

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
_MIN_ROWS = 20
_SILHOUETTE_SAMPLE = 10_000


def train_kmeans(
    df: pd.DataFrame, target: str | None, params: dict[str, Any]
) -> TrainingResult:
    if target is not None:
        raise ValueError("kmeans no usa columna objetivo (target)")
    valid = validate_params(Algorithm.KMEANS, params)
    n_clusters = valid.get("n_clusters", 5)
    n_init = valid.get("n_init", 10)
    random_state = valid.get("random_state", 42)
    features = valid.get("features", DEFAULT_FEATURES)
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
