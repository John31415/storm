import joblib
import pandas as pd
import pytest
from fastapi.testclient import TestClient
from sklearn.linear_model import LinearRegression

from storm.api.app import create_app
from storm.api.settings import Settings
from storm.infrastructure.cluster.fake_cluster import FakeCluster
from storm.infrastructure.storage.filesystem_artifact_store import (
    FilesystemArtifactStore,
)


@pytest.fixture
def env(tmp_path):
    root = tmp_path / "datasets"
    root.mkdir()
    (root / "mpg.csv").write_bytes(b"a,b\n1,2\n")
    artifacts = tmp_path / "artifacts"
    cluster = FakeCluster(artifacts=FilesystemArtifactStore(artifacts))
    app = create_app(
        Settings(
            database_url="sqlite://",
            datasets_root=str(root),
            artifacts_root=str(artifacts),
        ),
        cluster=cluster.ports(),
    )
    client = TestClient(app)
    dataset = client.post(
        "/datasets", json={"name": "auto-mpg", "path": "mpg.csv"}
    ).json()
    return client, cluster, dataset, artifacts


def train(env, n):
    client, cluster, dataset, artifacts = env
    job = client.post(
        "/jobs",
        json={
            "dataset_id": dataset["id"],
            "algorithm": "linear_regression",
            "target": "mpg",
        },
    ).json()
    key = f"models/{job['id']}/model.joblib"
    X = pd.DataFrame({"a": [1.0, 2.0, 3.0, 4.0], "b": [0.0, 1.0, 0.0, 1.0]})
    model = LinearRegression().fit(X, [2 * a + b for a, b in zip(X["a"], X["b"])])
    path = artifacts / key
    path.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump({"model": model, "features": ["a", "b"], "target": "y"}, path)
    cluster.finish(job["id"], key=key)
    return client.get(f"/jobs/{job['id']}").json()


def logs(client):
    return client.app.state.inference_service._logs.list()


def test_predict_with_active_model(env):
    client, *_ = env
    job = train(env, 1)
    response = client.post(
        f"/inference/{job['model_id']}", json={"features": {"a": 5, "b": 1}}
    )
    assert response.status_code == 200
    assert response.json()["prediction"] == pytest.approx(11.0)
    assert response.json()["model_id"] == job["model_id"]


def test_success_is_logged(env):
    client, *_ = env
    job = train(env, 1)
    client.post(f"/inference/{job['model_id']}", json={"features": {"a": 1, "b": 0}})
    [log] = logs(client)
    assert log.model_id == job["model_id"] and log.success is True
    assert log.latency_ms >= 0


@pytest.mark.parametrize("features", [{"a": 1}, {"a": 1, "b": 0, "c": 3}, {}])
def test_wrong_features_422_and_logged_as_error(env, features):
    client, *_ = env
    job = train(env, 1)
    response = client.post(f"/inference/{job['model_id']}", json={"features": features})
    assert response.status_code == 422
    assert response.json()["error"] == "invalid_features"
    [log] = logs(client)
    assert log.success is False


def test_string_in_numeric_model_is_invalid_features_and_logged(env):
    client, *_ = env
    job = train(env, 1)
    response = client.post(
        f"/inference/{job['model_id']}", json={"features": {"a": "x", "b": 0}}
    )
    assert response.status_code == 422
    assert response.json()["error"] == "invalid_features"
    [log] = logs(client)
    assert log.success is False


def test_numeric_string_is_not_coerced(env):
    client, *_ = env
    job = train(env, 1)
    response = client.post(
        f"/inference/{job['model_id']}", json={"features": {"a": "5", "b": 1}}
    )
    assert response.status_code == 422
    assert response.json()["error"] == "invalid_features"


def test_unknown_model_404_not_logged(env):
    client, *_ = env
    response = client.post("/inference/nope", json={"features": {"a": 1}})
    assert response.status_code == 404
    assert response.json()["error"] == "model_not_found"
    assert logs(client) == []


def test_inactive_model_409_not_logged(env):
    client, *_ = env
    old = train(env, 1)
    train(env, 2)
    response = client.post(
        f"/inference/{old['model_id']}", json={"features": {"a": 1, "b": 0}}
    )
    assert response.status_code == 409
    assert response.json()["error"] == "model_not_deployed"
    assert logs(client) == []


def test_log_failure_does_not_break_inference(env):
    client, *_ = env
    job = train(env, 1)

    def boom(log):
        raise RuntimeError("bd caída")

    client.app.state.inference_service._logs.add = boom
    response = client.post(
        f"/inference/{job['model_id']}", json={"features": {"a": 1, "b": 0}}
    )
    assert response.status_code == 200


def test_stats_endpoint(env):
    client, *_ = env
    assert client.get("/inference/stats").json()["global"]["total"] == 0
    job = train(env, 1)
    client.post(f"/inference/{job['model_id']}", json={"features": {"a": 1, "b": 0}})
    client.post(f"/inference/{job['model_id']}", json={"features": {"a": 1}})
    body = client.get("/inference/stats").json()
    assert body["global"]["total"] == 2
    assert body["global"]["errors"] == 1
    assert body["by_model"][0]["model_id"] == job["model_id"]
