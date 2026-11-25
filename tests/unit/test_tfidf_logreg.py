import json

import pandas as pd
import pytest

from storm.ml.tfidf_logreg import train_tfidf_logreg


def frame(n=60) -> pd.DataFrame:
    rows = []
    for i in range(n):
        if i % 2 == 0:
            rows.append(
                {
                    "title": "stocks market",
                    "description": f"oil shares profit {i}",
                    "label": 1,
                }
            )
        else:
            rows.append(
                {
                    "title": "football match",
                    "description": f"goal team coach {i}",
                    "label": 2,
                }
            )
    return pd.DataFrame(rows)


def test_separable_text_is_learned():
    result = train_tfidf_logreg(frame(), "label", {})
    assert result.metrics["accuracy"] == pytest.approx(1.0)
    assert result.metrics["n_classes"] == 2


def test_metrics_are_json_serializable():
    json.dumps(train_tfidf_logreg(frame(), "label", {}).metrics)


def test_bundle_pipeline_predicts_text():
    bundle = train_tfidf_logreg(frame(), "label", {}).bundle
    assert bundle["features"] == ["text"]
    assert bundle["model"].predict(["football goal team"])[0] == 2
    json.dumps(bundle["classes"])


def test_null_rows_are_dropped():
    df = frame()
    df.loc[0, "title"] = None
    df.loc[1, "label"] = None
    assert train_tfidf_logreg(df, "label", {}).metrics["rows_dropped"] == 2


def test_missing_column_raises():
    with pytest.raises(ValueError):
        train_tfidf_logreg(frame().drop(columns=["description"]), "label", {})


@pytest.mark.parametrize(
    "params", [{"alpha": 1}, {"max_features": 10}, {"max_iter": 0}, {"test_size": 1.5}]
)
def test_invalid_params_rejected(params):
    with pytest.raises(ValueError):
        train_tfidf_logreg(frame(), "label", params)


def test_too_few_rows_raises():
    with pytest.raises(ValueError):
        train_tfidf_logreg(frame(n=10), "label", {})


def test_single_class_raises():
    df = frame()
    df["label"] = 1
    with pytest.raises(ValueError):
        train_tfidf_logreg(df, "label", {})
