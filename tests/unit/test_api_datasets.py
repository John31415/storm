import pytest
from fastapi.testclient import TestClient

from storm.api.app import create_app
from storm.api.settings import Settings
from storm.infrastructure.cluster.fake_cluster import FakeCluster


@pytest.fixture
def root(tmp_path):
    path = tmp_path / "datasets"
    path.mkdir()
    (path / "auto-mpg.csv").write_bytes(b"a,b\n1,2\n")
    return path


@pytest.fixture
def client(root):
    app = create_app(
        Settings(database_url="sqlite://", datasets_root=str(root)),
        cluster=FakeCluster().ports(),
    )
    return TestClient(app)


def register(client, name="auto-mpg", path="auto-mpg.csv"):
    return client.post("/datasets", json={"name": name, "path": path})


def test_register_returns_201_and_dataset(client):
    response = register(client)
    assert response.status_code == 201
    body = response.json()
    assert body["name"] == "auto-mpg"
    assert body["path"] == "auto-mpg.csv"
    assert body["format"] == "csv"
    assert body["size_bytes"] == 8
    assert body["id"] and body["created_at"]


def test_list_datasets(client):
    assert client.get("/datasets").json() == []
    created = register(client).json()
    listed = client.get("/datasets")
    assert listed.status_code == 200
    assert [d["id"] for d in listed.json()] == [created["id"]]


def test_get_dataset(client):
    created = register(client).json()
    response = client.get(f"/datasets/{created['id']}")
    assert response.status_code == 200
    assert response.json() == created


def test_get_unknown_dataset_is_404(client):
    response = client.get("/datasets/nope")
    assert response.status_code == 404
    assert response.json()["error"] == "dataset_not_found"


def test_duplicate_name_is_409(client):
    register(client)
    response = register(client)
    assert response.status_code == 409
    assert response.json()["error"] == "dataset_already_exists"


def test_missing_file_is_404(client):
    response = register(client, name="x", path="no-existe.csv")
    assert response.status_code == 404
    assert response.json()["error"] == "dataset_file_not_found"


@pytest.mark.parametrize("bad", ["../x.csv", "/etc/passwd", ""])
def test_invalid_path_is_422(client, bad):
    response = register(client, name="x", path=bad)
    assert response.status_code == 422
    assert response.json()["error"] == "invalid_dataset_path"


def test_unsupported_format_is_422(client, root):
    (root / "notes.txt").write_bytes(b"hola")
    response = register(client, name="notes", path="notes.txt")
    assert response.status_code == 422
    assert response.json()["error"] == "unsupported_dataset_format"


def test_blank_name_is_422_and_nothing_persisted(client):
    response = register(client, name="   ")
    assert response.status_code == 422
    assert response.json()["error"] == "validation_error"
    assert client.get("/datasets").json() == []


def test_missing_field_is_422(client):
    response = client.post("/datasets", json={"name": "x"})
    assert response.status_code == 422
    body = response.json()
    assert body["error"] == "validation_error"
    assert "path" in body["detail"]


def test_unknown_route_uses_same_error_format(client):
    response = client.get("/nope")
    assert response.status_code == 404
    assert response.json()["error"] == "http_error"
