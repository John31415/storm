import pytest
from fastapi.testclient import TestClient

from storm.api.app import create_app
from storm.api.main import create_node_app
from storm.api.settings import Settings
from storm.infrastructure.cluster.fake_cluster import FakeCluster


def test_healthz_reports_liveness_and_node_id(tmp_path, monkeypatch):
    monkeypatch.setenv("STORM_NODE_ID", "n3")
    app = create_app(
        Settings(database_url="sqlite://", datasets_root=str(tmp_path)),
        cluster=FakeCluster().ports(),
    )
    response = TestClient(app).get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "component": "api", "node_id": "n3"}


def test_healthz_is_not_part_of_the_v1_openapi_contract(tmp_path):
    app = create_app(
        Settings(database_url="sqlite://", datasets_root=str(tmp_path)),
        cluster=FakeCluster().ports(),
    )
    assert "/healthz" not in TestClient(app).get("/openapi.json").json()["paths"]


def test_node_app_with_fake_backend_answers_healthz(tmp_path, monkeypatch):
    monkeypatch.setenv("STORM_API_BACKEND", "fake")
    monkeypatch.setenv("STORM_DATABASE_URL", "sqlite://")
    monkeypatch.setenv("STORM_DATASETS_ROOT", str(tmp_path))
    monkeypatch.setenv("STORM_ARTIFACTS_ROOT", str(tmp_path / "artifacts"))
    assert TestClient(create_node_app()).get("/healthz").status_code == 200


def test_node_app_default_backend_refuses_to_start_until_block_5(monkeypatch):
    monkeypatch.delenv("STORM_API_BACKEND", raising=False)
    with pytest.raises(RuntimeError, match="Bloque 5"):
        create_node_app()


def test_node_app_rejects_unknown_backend(monkeypatch):
    monkeypatch.setenv("STORM_API_BACKEND", "magia")
    with pytest.raises(RuntimeError, match="inválido"):
        create_node_app()
