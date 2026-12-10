import joblib
import pandas as pd
import pytest
from fastapi.testclient import TestClient
from sklearn.linear_model import LinearRegression

from storm.api.app import create_app
from storm.api.settings import Settings
from storm.application.services.deployment_service import ModelNotDeployed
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


def train(env, n, write_artifact=True):
    """Crea un job y lo termina como lo haría un worker. `n` se conserva por
    compatibilidad con las llamadas existentes."""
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
    if write_artifact:
        X = pd.DataFrame({"a": [1.0, 2.0, 3.0, 4.0]})
        model = LinearRegression().fit(X, [2.0 * v for v in X["a"]])
        path = artifacts / key
        path.parent.mkdir(parents=True, exist_ok=True)
        joblib.dump({"model": model, "features": ["a"], "target": "y"}, path)
    cluster.finish(job["id"], key=key)
    return client.get(f"/jobs/{job['id']}").json()


def test_deploy_returns_active_model(env):
    client, *_ = env
    job = train(env, 1)
    response = client.post(f"/models/{job['model_id']}/deploy")
    assert response.status_code == 200
    assert response.json()["is_active"] is True


def test_deploy_older_version_rolls_back(env):
    client, *_ = env
    v1 = train(env, 1)
    train(env, 2)
    assert client.post(f"/models/{v1['model_id']}/deploy").status_code == 200
    active = [m for m in client.get("/models").json() if m["is_active"]]
    assert [m["version"] for m in active] == [1]


def test_deploy_unknown_model_is_404(env):
    client, *_ = env
    response = client.post("/models/nope/deploy")
    assert response.status_code == 404
    assert response.json()["error"] == "model_not_found"


def test_deploy_missing_artifact_is_503_and_keeps_active(env):
    client, *_ = env
    train(env, 1)
    broken = train(env, 2, write_artifact=False)
    v1 = [m for m in client.get("/models").json() if m["version"] == 1][0]
    # v2 es la activa; probamos a desplegar v1 con v2 intacta y luego v2 roto
    client.post(f"/models/{v1['id']}/deploy")
    response = client.post(f"/models/{broken['model_id']}/deploy")
    assert response.status_code == 503
    assert response.json()["error"] == "model_artifact_unavailable"
    active = [m for m in client.get("/models").json() if m["is_active"]]
    assert [m["version"] for m in active] == [1]


def test_inactive_model_is_not_servable(env):
    client, *_ = env
    v1 = train(env, 1)
    train(env, 2)
    with pytest.raises(ModelNotDeployed):
        client.app.state.deployment_service.get_loaded(v1["model_id"])


def test_active_model_loads_lazily_without_deploy(env):
    client, *_ = env
    job = train(env, 1)
    model, loaded = client.app.state.deployment_service.get_loaded(job["model_id"])
    assert model.is_active
    assert loaded.predict({"a": 5.0}) == pytest.approx(10.0)


def test_deploy_response_includes_algorithm(env):
    client, *_ = env
    job = train(env, 1)
    response = client.post(f"/models/{job['model_id']}/deploy")
    assert response.json()["algorithm"] == "linear_regression"
