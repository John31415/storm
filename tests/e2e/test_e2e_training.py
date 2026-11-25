import time
from pathlib import Path

import joblib
import pytest
from fastapi.testclient import TestClient

from storm.api.app import create_app
from storm.api.settings import Settings

REPO_DATASETS = Path(__file__).resolve().parents[2] / "datasets"
MPG = REPO_DATASETS / "auto-mpg" / "auto-mpg.csv"


@pytest.fixture
def client(tmp_path, monkeypatch):
    if not MPG.is_file():
        pytest.skip("datasets/auto-mpg/auto-mpg.csv no está disponible")

    artifacts = tmp_path / "artifacts"
    # Antes de ray.init, para que los workers locales hereden el entorno.
    monkeypatch.setenv("STORM_DATASETS_ROOT", str(REPO_DATASETS))
    monkeypatch.setenv("STORM_ARTIFACTS_ROOT", str(artifacts))

    settings = Settings(
        database_url="sqlite://",
        datasets_root=str(REPO_DATASETS),
        ray_address=None,
    )
    with TestClient(create_app(settings)) as test_client:
        test_client.artifacts = artifacts
        yield test_client


def wait_for_terminal(client, job_id, timeout=120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        job = client.get(f"/jobs/{job_id}").json()
        if job["status"] in ("SUCCEEDED", "FAILED"):
            return job
        time.sleep(0.5)
    raise TimeoutError(job_id)


def test_linear_regression_end_to_end(client):
    dataset = client.post(
        "/datasets", json={"name": "auto-mpg", "path": "auto-mpg/auto-mpg.csv"}
    ).json()

    created = client.post(
        "/jobs",
        json={
            "dataset_id": dataset["id"],
            "algorithm": "linear_regression",
            "target": "mpg",
        },
    )
    assert created.status_code == 201

    job = wait_for_terminal(client, created.json()["id"])
    assert job["status"] == "SUCCEEDED", job.get("error")
    assert job["model_id"]
    assert job["metrics"]["rows_dropped"] == 6
    assert 0.5 < job["metrics"]["r2"] < 1.0

    artifact = client.artifacts / "models" / job["id"] / "model.joblib"
    assert artifact.is_file()
    bundle = joblib.load(artifact)
    assert bundle["target"] == "mpg"
    assert "horsepower" in bundle["features"]
