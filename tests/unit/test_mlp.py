import json
import warnings

import numpy as np
import pandas as pd
import pytest

from storm.ml.mlp import train_mlp


def digits_like(n=120) -> pd.DataFrame:
    rng = np.random.default_rng(0)
    rows = []
    for i in range(n):
        label = i % 2
        base = np.zeros(16)
        base[:8] = 200 if label == 0 else 0
        base[8:] = 0 if label == 0 else 200
        rows.append([label, *(base + rng.integers(0, 20, 16))])
    return pd.DataFrame(rows, columns=["label", *[f"pixel{i}" for i in range(16)]])


FAST = {"max_iter": 100, "hidden_layer_size": 8}


def test_separable_patterns_are_learned():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        m = train_mlp(digits_like(), "label", FAST).metrics
    assert m["accuracy"] > 0.9
    assert m["n_features"] == 16 and m["n_classes"] == 2


def test_metrics_are_json_serializable():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        json.dumps(train_mlp(digits_like(), "label", FAST).metrics)


def test_bundle_pipeline_predicts_rows():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        bundle = train_mlp(digits_like(), "label", FAST).bundle
    assert bundle["features"][0] == "pixel0" and len(bundle["features"]) == 16
    row = pd.DataFrame([[200] * 8 + [0] * 8], columns=bundle["features"])
    assert bundle["model"].predict(row)[0] == 0


def test_null_rows_are_dropped():
    df = digits_like()
    df.loc[0, "pixel3"] = np.nan
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        assert train_mlp(df, "label", FAST).metrics["rows_dropped"] == 1


def test_missing_or_empty_target_raises():
    with pytest.raises(ValueError):
        train_mlp(digits_like(), None, FAST)
    with pytest.raises(ValueError):
        train_mlp(digits_like(), "nope", FAST)


def test_too_few_rows_raises():
    with pytest.raises(ValueError):
        train_mlp(digits_like(n=10), "label", FAST)


@pytest.mark.parametrize(
    "params",
    [
        {"alpha": 1},
        {"hidden_layer_size": 0},
        {"hidden_layer_size": 2000},
        {"max_iter": 0},
        {"test_size": 1.5},
    ],
)
def test_invalid_params_rejected(params):
    with pytest.raises(ValueError):
        train_mlp(digits_like(), "label", params)


def test_bundle_survives_joblib_roundtrip(tmp_path):
    import joblib

    bundle = train_mlp(digits_like(), "label", FAST).bundle
    path = tmp_path / "m.joblib"
    joblib.dump(bundle, path)
    loaded = joblib.load(path)
    row = pd.DataFrame([[200] * 8 + [0] * 8], columns=loaded["features"])
    assert loaded["model"].predict(row)[0] == 0


def test_predictions_use_original_labels():
    df = digits_like()
    df["label"] = df["label"].map({0: 3, 1: 7})
    model = train_mlp(df, "label", FAST).bundle["model"]
    predicted = model.predict(df.drop(columns="label"))
    assert set(predicted.tolist()) <= {3, 7}


def test_backprop_matches_numerical_gradients():
    from storm.ml.mlp import (
        _cross_entropy_loss,
        backward_propagation,
        forward_propagation,
    )

    rng = np.random.default_rng(0)
    n_x, n_h, n_c, m = 5, 4, 3, 6
    X = rng.normal(size=(n_x, m))
    Y = rng.integers(0, n_c, size=m)
    params = [
        rng.normal(size=(n_h, n_x)),
        rng.normal(size=(n_h, 1)),
        rng.normal(size=(n_c, n_h)),
        rng.normal(size=(n_c, 1)),
    ]

    def loss():
        _, _, Z2, _ = forward_propagation(*params, X)
        return _cross_entropy_loss(Z2, Y)

    Z1, A1, Z2, A2 = forward_propagation(*params, X)
    grads = backward_propagation(X, Y, Z1, A1, A2, params[2], n_c)

    eps = 1e-6
    for p, analytic in zip(params, grads):
        numeric = np.zeros_like(p)
        for idx in np.ndindex(*p.shape):
            old = p[idx]
            p[idx] = old + eps
            plus = loss()
            p[idx] = old - eps
            minus = loss()
            p[idx] = old
            numeric[idx] = (plus - minus) / (2 * eps)
        assert np.allclose(analytic, numeric, atol=1e-6, rtol=1e-4)
