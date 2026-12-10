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


def post_job(client, dataset, **kw):
    body = {
        "dataset_id": dataset["id"],
        "algorithm": "linear_regression",
        "target": "mpg",
    }
    return client.post("/jobs", json={**body, **kw})


def test_create_job_returns_201_pending(env):
    client, _, dataset = env
    response = post_job(client, dataset, params={"test_size": 0.3})
    assert response.status_code == 201
    body = response.json()
    assert body["status"] == "PENDING"
    assert body["algorithm"] == "linear_regression"
    assert body["params"] == {"target": "mpg", "test_size": 0.3}
    assert body["model_id"] is None


def test_execution_id_is_not_exposed(env):
    client, _, dataset = env
    assert "execution_id" not in post_job(client, dataset).json()


def test_new_job_exposes_cluster_fields_with_neutral_values(env):
    client, _, dataset = env
    body = post_job(client, dataset).json()
    assert (body["attempt"], body["worker"], body["error_code"]) == (0, None, None)


def test_get_job_shows_progress_reported_by_the_cluster(env):
    client, cluster, dataset = env
    job_id = post_job(client, dataset).json()["id"]
    assert client.get(f"/jobs/{job_id}").json()["status"] == "PENDING"
    cluster.run(job_id, worker="n2")
    running = client.get(f"/jobs/{job_id}").json()
    assert (running["status"], running["worker"], running["attempt"]) == (
        "RUNNING",
        "n2",
        1,
    )
    cluster.finish(job_id, r2=0.9)
    done = client.get(f"/jobs/{job_id}").json()
    assert done["status"] == "SUCCEEDED"
    assert done["metrics"] == {"r2": 0.9}
    assert done["model_id"]


def test_failed_job_exposes_error_and_stable_code(env):
    client, cluster, dataset = env
    job_id = post_job(client, dataset).json()["id"]
    cluster.fail(job_id, "sin datos")
    failed = client.get(f"/jobs/{job_id}").json()
    assert failed["status"] == "FAILED"
    assert "sin datos" in failed["error"]
    assert failed["error_code"] == "training_error"


def test_list_jobs(env):
    client, _, dataset = env
    assert client.get("/jobs").json() == []
    first = post_job(client, dataset).json()
    second = post_job(client, dataset).json()
    assert [j["id"] for j in client.get("/jobs").json()] == [first["id"], second["id"]]


def test_get_unknown_job_is_404(env):
    client, *_ = env
    response = client.get("/jobs/nope")
    assert response.status_code == 404
    assert response.json()["error"] == "job_not_found"


def test_unknown_dataset_is_404(env):
    client, _, dataset = env
    response = client.post(
        "/jobs",
        json={"dataset_id": "nope", "algorithm": "linear_regression", "target": "mpg"},
    )
    assert response.status_code == 404
    assert response.json()["error"] == "dataset_not_found"


def test_unavailable_algorithm_is_422(env):
    client, _, dataset = env
    response = post_job(client, dataset, algorithm="no_existe")
    assert response.status_code == 422
    assert response.json()["error"] == "algorithm_not_available"


def test_blank_target_is_422(env):
    client, _, dataset = env
    response = post_job(client, dataset, target="  ")
    assert response.status_code == 422
    assert response.json()["error"] == "invalid_job_params"


def test_missing_field_is_422(env):
    client, *_ = env
    response = client.post("/jobs", json={"algorithm": "linear_regression"})
    assert response.status_code == 422
    assert response.json()["error"] == "validation_error"


def test_cluster_unavailable_is_503_and_creates_no_job(env):
    client, cluster, dataset = env
    cluster.available = False
    response = post_job(client, dataset)
    assert response.status_code == 503
    assert response.json()["error"] == "submission_failed"
    assert response.json()["job_id"]
    cluster.available = True
    assert client.get("/jobs").json() == []


def test_invalid_params_are_422_and_create_no_job(env):
    client, _, dataset = env
    response = post_job(
        client, dataset, algorithm="mlp", target="label", params={"max_iter": 0}
    )
    assert response.status_code == 422
    assert response.json()["error"] == "invalid_job_params"
    assert "max_iter" in response.json()["detail"]
    assert client.get("/jobs").json() == []
