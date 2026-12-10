import pytest
from fastapi.testclient import TestClient

from storm.api.app import create_app
from storm.api.settings import Settings
from storm.infrastructure.cluster.fake_cluster import FakeCluster


@pytest.fixture
def env(tmp_path):
    root = tmp_path / "datasets"
    root.mkdir()
    (root / "mpg.csv").write_bytes(b"a,b\n1,2\n")
    cluster = FakeCluster()
    app = create_app(
        Settings(database_url="sqlite://", datasets_root=str(root)),
        cluster=cluster.ports(),
    )
    client = TestClient(app)
    dataset = client.post(
        "/datasets", json={"name": "auto-mpg", "path": "mpg.csv"}
    ).json()
    return client, cluster, dataset


def train(env, n):
    """Crea el job n-ésimo y lo termina como un worker; devuelve el job final."""
    client, cluster, dataset = env
    job = client.post(
        "/jobs",
        json={
            "dataset_id": dataset["id"],
            "algorithm": "linear_regression",
            "target": "mpg",
        },
    ).json()
    cluster.finish(job["id"], key=f"models/{job['id']}/model.joblib", r2=0.5 + n / 10)
    return client.get(f"/jobs/{job['id']}").json()


def test_list_empty(env):
    client, *_ = env
    assert client.get("/models").json() == []


def test_model_appears_after_job_succeeds(env):
    client, *_ = env
    job = train(env, 1)
    models = client.get("/models").json()
    assert len(models) == 1
    assert models[0]["id"] == job["model_id"]
    assert models[0]["name"] == "auto-mpg-linear_regression"
    assert models[0]["version"] == 1
    assert models[0]["is_active"] is True


def test_artifact_path_is_not_exposed(env):
    client, *_ = env
    train(env, 1)
    assert "artifact_path" not in client.get("/models").json()[0]


def test_get_model(env):
    client, *_ = env
    job = train(env, 1)
    response = client.get(f"/models/{job['model_id']}")
    assert response.status_code == 200
    assert response.json()["job_id"] == job["id"]


def test_get_unknown_model_is_404(env):
    client, *_ = env
    response = client.get("/models/nope")
    assert response.status_code == 404
    assert response.json()["error"] == "model_not_found"


def test_versions_and_single_active(env):
    client, *_ = env
    train(env, 1)
    train(env, 2)
    models = client.get("/models").json()
    assert sorted(m["version"] for m in models) == [1, 2]
    assert [m["version"] for m in models if m["is_active"]] == [2]


def test_filter_by_name(env):
    client, *_ = env
    train(env, 1)
    name = "auto-mpg-linear_regression"
    assert len(client.get("/models", params={"name": name}).json()) == 1
    assert client.get("/models", params={"name": "otro"}).json() == []


def test_algorithm_is_exposed(env):
    client, *_ = env
    job = train(env, 1)
    assert client.get("/models").json()[0]["algorithm"] == "linear_regression"
    one = client.get(f"/models/{job['model_id']}").json()
    assert one["algorithm"] == "linear_regression"
