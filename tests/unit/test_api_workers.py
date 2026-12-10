import pytest
from fastapi.testclient import TestClient

from storm.api.app import create_app
from storm.api.settings import Settings
from storm.infrastructure.cluster.fake_cluster import FakeCluster


@pytest.fixture
def client(tmp_path):
    app = create_app(
        Settings(database_url="sqlite://", datasets_root=str(tmp_path)),
        cluster=FakeCluster().ports(),
    )
    return TestClient(app)


def test_lists_alive_and_dead_workers(client):
    body = client.get("/workers").json()
    assert [(w["status"], w["cpus_total"]) for w in body] == [
        ("ALIVE", 2.0),
        ("DEAD", 0.0),
    ]
    assert set(body[0]) == {"hostname", "status", "cpus_total"}


def test_filter_alive(client):
    body = client.get("/workers", params={"status": "ALIVE"}).json()
    assert [w["status"] for w in body] == ["ALIVE"]


def test_invalid_status_is_422(client):
    response = client.get("/workers", params={"status": "FOO"})
    assert response.status_code == 422
    assert response.json()["error"] == "validation_error"
