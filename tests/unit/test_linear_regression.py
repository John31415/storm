import json

import numpy as np
import pandas as pd
import pytest

from storm.ml.linear_regression import train_linear_regression


def linear_frame(n=50) -> pd.DataFrame:
    rng = np.random.default_rng(0)
    x1, x2 = rng.normal(size=n), rng.normal(size=n)
    return pd.DataFrame({"x1": x1, "x2": x2, "y": 2 * x1 + 3 * x2 + 1})


def test_perfect_linear_relation_gives_r2_1():
    result = train_linear_regression(linear_frame(), "y", {})
    assert result.metrics["r2"] == pytest.approx(1.0)
    assert result.metrics["features"] == ["x1", "x2"]


def test_metrics_are_json_serializable():
    result = train_linear_regression(linear_frame(), "y", {})
    json.dumps(result.metrics)


def test_non_numeric_columns_are_dropped():
    df = linear_frame().assign(name=["car"] * 50)
    result = train_linear_regression(df, "y", {})
    assert "name" not in result.metrics["features"]


def test_rows_with_missing_values_are_dropped():
    df = linear_frame()
    df["x2"] = df["x2"].astype(object)
    df.loc[0, "x1"] = np.nan
    df.loc[1, "x2"] = "?"
    result = train_linear_regression(df, "y", {})
    assert result.metrics["rows_dropped"] == 2
    assert result.metrics["n_train"] + result.metrics["n_test"] == 48


def test_missing_target_raises():
    with pytest.raises(ValueError):
        train_linear_regression(linear_frame(), "nope", {})


def test_unknown_param_rejected():
    with pytest.raises(ValueError):
        train_linear_regression(linear_frame(), "y", {"alpha": 1})


def test_too_few_rows_raises():
    with pytest.raises(ValueError):
        train_linear_regression(linear_frame(n=3), "y", {})
