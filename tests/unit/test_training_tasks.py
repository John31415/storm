import json

import joblib
import pandas as pd
import pytest

from storm.application.interfaces.artifact_store import ArtifactAlreadyExists
from storm.infrastructure.execution.task_registry import get_task
from storm.infrastructure.execution.training_tasks import linear_regression_task


@pytest.fixture
def env(tmp_path, monkeypatch):
    datasets = tmp_path / "datasets"
    artifacts = tmp_path / "artifacts"
    datasets.mkdir()
    pd.DataFrame(
        {
            "x1": range(40),
            "x2": [v % 7 for v in range(40)],
            "y": [2 * v + (v % 7) for v in range(40)],
            "name": ["car"] * 40,
        }
    ).to_csv(datasets / "toy.csv", index=False)
    monkeypatch.setenv("STORM_DATASETS_ROOT", str(datasets))
    monkeypatch.setenv("STORM_ARTIFACTS_ROOT", str(artifacts))
    return artifacts


def payload(job_id="j-1", path="toy.csv"):
    return {"dataset_path": path, "target": "y", "params": {}, "job_id": job_id}


def test_task_is_registered():
    assert get_task("linear_regression") is linear_regression_task


def test_trains_and_saves_artifact(env):
    result = linear_regression_task(payload())
    assert result["artifact_key"] == "models/j-1/model.joblib"
    assert (env / result["artifact_key"]).is_file()


def test_artifact_is_loadable_and_predicts(env):
    result = linear_regression_task(payload())
    bundle = joblib.load(env / result["artifact_key"])
    assert bundle["features"] == ["x1", "x2"]
    prediction = bundle["model"].predict(
        pd.DataFrame([[10, 3]], columns=bundle["features"])
    )
    assert prediction[0] == pytest.approx(23.0)


def test_result_is_json_serializable(env):
    json.dumps(linear_regression_task(payload()))


def test_same_job_twice_is_rejected(env):
    linear_regression_task(payload())
    with pytest.raises(ArtifactAlreadyExists):
        linear_regression_task(payload())


def test_path_escaping_root_rejected_and_no_artifact(env):
    with pytest.raises(ValueError):
        linear_regression_task(payload(path="../toy.csv"))
    assert not env.exists() or not any(env.rglob("*.joblib"))


def test_missing_dataset_file(env):
    with pytest.raises(FileNotFoundError):
        linear_regression_task(payload(path="nope.csv"))


def test_tfidf_logreg_task_trains_and_saves(env):
    from storm.infrastructure.execution.training_tasks import tfidf_logreg_task

    datasets = env.parent / "datasets"
    pd.DataFrame(
        {
            "title": ["stocks market", "football match"] * 20,
            "description": ["oil shares profit", "goal team coach"] * 20,
            "label": [1, 2] * 20,
        }
    ).to_csv(datasets / "news.csv", index=False)
    result = tfidf_logreg_task(
        {
            "dataset_path": "news.csv",
            "target": "label",
            "params": {},
            "job_id": "j-news",
        }
    )
    assert result["artifact_key"] == "models/j-news/model.joblib"
    assert (env / result["artifact_key"]).is_file()
    assert result["metrics"]["accuracy"] == 1.0
    json.dumps(result)


def test_kmeans_task_trains_and_saves(env):
    from storm.infrastructure.execution.training_tasks import kmeans_task

    datasets = env.parent / "datasets"
    pd.DataFrame(
        {"x": [0.0, 0.1, 10.0, 10.1] * 10, "y": [0.0, 0.2, 10.0, 10.2] * 10}
    ).to_csv(datasets / "pts.csv", index=False)
    result = kmeans_task(
        {
            "dataset_path": "pts.csv",
            "params": {"features": ["x", "y"], "n_clusters": 2},
            "job_id": "j-km",
        }
    )
    assert (env / result["artifact_key"]).is_file()
    assert result["metrics"]["n_clusters"] == 2
    json.dumps(result)


def test_mlp_task_trains_and_saves(env):
    import warnings

    from storm.infrastructure.execution.training_tasks import mlp_task

    datasets = env.parent / "datasets"
    rows = [
        [i % 2, *([200 if i % 2 == 0 else 0] * 4 + [0 if i % 2 == 0 else 200] * 4)]
        for i in range(60)
    ]
    pd.DataFrame(rows, columns=["label", *[f"pixel{i}" for i in range(8)]]).to_csv(
        datasets / "digits.csv", index=False
    )
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        result = mlp_task(
            {
                "dataset_path": "digits.csv",
                "target": "label",
                "params": {"hidden_layer_size": 8, "max_iter": 100},
                "job_id": "j-mlp",
            }
        )
    assert (env / result["artifact_key"]).is_file()
    assert result["metrics"]["n_classes"] == 2
    json.dumps(result)
