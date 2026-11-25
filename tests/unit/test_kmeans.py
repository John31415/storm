import json

import numpy as np
import pandas as pd
import pytest

from storm.ml.kmeans import DEFAULT_FEATURES, train_kmeans


def blobs(n=30) -> pd.DataFrame:
    rng = np.random.default_rng(0)
    centers = [(0, 0), (10, 10), (-10, 10)]
    rows = np.vstack([rng.normal(c, 0.5, size=(n, 2)) for c in centers])
    return pd.DataFrame(rows, columns=["x", "y"])


P = {"features": ["x", "y"], "n_clusters": 3}


def test_separated_blobs_are_found():
    m = train_kmeans(blobs(), None, P).metrics
    assert sorted(m["cluster_sizes"]) == [30, 30, 30]
    assert m["silhouette"] > 0.8
    assert m["n_samples"] == 90


def test_metrics_are_json_serializable():
    json.dumps(train_kmeans(blobs(), None, P).metrics)


def test_default_features_ignore_other_columns():
    rng = np.random.default_rng(1)
    df = pd.DataFrame(rng.normal(size=(200, 9)), columns=DEFAULT_FEATURES)
    df["Unnamed: 0"] = range(200)
    df["track_name"] = "x"
    df["popularity"] = 50
    m = train_kmeans(df, None, {}).metrics
    assert m["features"] == DEFAULT_FEATURES
    assert m["n_clusters"] == 5


def test_non_numeric_and_null_rows_are_dropped():
    df = blobs()
    df["y"] = df["y"].astype(object)
    df.loc[0, "y"] = "?"
    df.loc[1, "x"] = np.nan
    m = train_kmeans(df, None, P).metrics
    assert m["rows_dropped"] == 2
    assert m["n_samples"] == 88


def test_target_is_rejected():
    with pytest.raises(ValueError):
        train_kmeans(blobs(), "label", P)


def test_too_few_rows_raises():
    with pytest.raises(ValueError):
        train_kmeans(blobs(n=3).head(10), None, P)


def test_bundle_pipeline_assigns_clusters():
    bundle = train_kmeans(blobs(), None, P).bundle
    assert bundle["features"] == ["x", "y"] and bundle["target"] is None
    a, b = bundle["model"].predict(
        pd.DataFrame([[0.1, 0.1], [-0.1, 0.2]], columns=["x", "y"])
    )
    assert a == b


def test_silhouette_is_computed_on_a_sample(monkeypatch):
    monkeypatch.setattr("storm.ml.kmeans._SILHOUETTE_SAMPLE", 50)
    m = train_kmeans(blobs(), None, P).metrics
    assert m["silhouette_sample_size"] == 50


@pytest.mark.parametrize(
    "params",
    [
        {"alpha": 1},
        {"n_clusters": 1},
        {"n_clusters": 51},
        {"n_init": 0},
        {"features": []},
        {"features": "x"},
        {"features": ["nope"]},
    ],
)
def test_invalid_params_rejected(params):
    with pytest.raises(ValueError):
        train_kmeans(blobs(), None, params)
