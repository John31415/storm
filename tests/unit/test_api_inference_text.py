import joblib
import pytest
from fastapi.testclient import TestClient
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline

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
    (root / "news.csv").write_bytes(b"a,b\n1,2\n")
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
    dataset = client.post("/datasets", json={"name": "news", "path": "news.csv"}).json()
    job = client.post(
        "/jobs",
        json={
            "dataset_id": dataset["id"],
            "algorithm": "tfidf_logreg",
            "target": "label",
        },
    ).json()
    key = f"models/{job['id']}/model.joblib"
    texts = ["stocks market oil", "football goal team"] * 10
    pipe = Pipeline([("t", TfidfVectorizer()), ("l", LogisticRegression())])
    pipe.fit(texts, [1, 2] * 10)
    path = artifacts / key
    path.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump({"model": pipe, "features": ["text"], "target": "label"}, path)
    cluster.finish(job["id"], key=key)
    done = client.get(f"/jobs/{job['id']}").json()
    return client, done["model_id"]


def test_text_prediction_returns_integer_label(env):
    client, model_id = env
    response = client.post(
        f"/inference/{model_id}", json={"features": {"text": "football goal"}}
    )
    assert response.status_code == 200
    assert response.json()["prediction"] == 2
    assert isinstance(response.json()["prediction"], int)


def test_number_in_text_model_is_invalid(env):
    client, model_id = env
    response = client.post(f"/inference/{model_id}", json={"features": {"text": 5}})
    assert response.status_code == 422
    assert response.json()["error"] == "invalid_features"


def test_wrong_feature_name_is_invalid(env):
    client, model_id = env
    response = client.post(f"/inference/{model_id}", json={"features": {"x": "hola"}})
    assert response.status_code == 422
    assert response.json()["error"] == "invalid_features"


def test_text_model_can_be_deployed(env):
    client, model_id = env
    response = client.post(f"/models/{model_id}/deploy")
    assert response.status_code == 200
