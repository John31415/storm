import pytest
from fastapi.testclient import TestClient

from storm.api.app import create_app
from storm.api.settings import Settings
from fakes import FakeExecutor


@pytest.fixture
def env(tmp_path):
    root = tmp_path / "datasets"
    root.mkdir()
    (root / "mpg.csv").write_bytes(b"a,b\n1,2\n")
    executor = FakeExecutor()
    app = create_app(
        Settings(database_url="sqlite://", datasets_root=str(root)),
        executor=executor,
    )
    client = TestClient(app)
    dataset = client.post(
        "/datasets", json={"name": "auto-mpg", "path": "mpg.csv"}
    ).json()
    return client, executor, dataset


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


def test_get_job_syncs_to_running_then_succeeded(env):
    client, executor, dataset = env
    job_id = post_job(client, dataset).json()["id"]
    assert client.get(f"/jobs/{job_id}").json()["status"] == "RUNNING"
    executor.finish("exec-1", r2=0.9)
    done = client.get(f"/jobs/{job_id}").json()
    assert done["status"] == "SUCCEEDED"
    assert done["metrics"] == {"r2": 0.9}
    assert done["model_id"]


def test_failed_job_exposes_error(env):
    client, executor, dataset = env
    job_id = post_job(client, dataset).json()["id"]
    executor.fail("exec-1", "sin datos")
    failed = client.get(f"/jobs/{job_id}").json()
    assert failed["status"] == "FAILED"
    assert "sin datos" in failed["error"]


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


@pytest.mark.parametrize("algorithm", ["no_existe"])
def test_unavailable_algorithm_is_422(env, algorithm):
    client, _, dataset = env
    response = post_job(client, dataset, algorithm=algorithm)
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


def test_submit_failure_is_503_and_job_is_failed(env):
    client, executor, dataset = env

    def boom(task_name, payload):
        raise RuntimeError("ray caído")

    executor.submit = boom
    response = post_job(client, dataset)
    assert response.status_code == 503
    assert response.json()["error"] == "submission_failed"
    [job] = client.get("/jobs").json()
    assert response.json()["job_id"] == job["id"]
    assert job["status"] == "FAILED"


def test_invalid_params_are_422_and_create_no_job(env):
    client, executor, dataset = env
    response = post_job(
        client, dataset, algorithm="mlp", target="label", params={"max_iter": 0}
    )
    assert response.status_code == 422
    assert response.json()["error"] == "invalid_job_params"
    assert "max_iter" in response.json()["detail"]
    assert client.get("/jobs").json() == []
    assert executor.submitted == []
