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
    monkeypatch.setenv("STORM_ALLOW_FAKE_BACKEND", "1")
    monkeypatch.setenv("STORM_DATABASE_URL", "sqlite://")
    monkeypatch.setenv("STORM_DATASETS_ROOT", str(tmp_path))
    monkeypatch.setenv("STORM_ARTIFACTS_ROOT", str(tmp_path / "artifacts"))
    assert TestClient(create_node_app()).get("/healthz").status_code == 200


def test_fake_backend_requires_explicit_opt_in(monkeypatch):
    monkeypatch.setenv("STORM_API_BACKEND", "fake")
    monkeypatch.delenv("STORM_ALLOW_FAKE_BACKEND", raising=False)
    with pytest.raises(RuntimeError, match="STORM_ALLOW_FAKE_BACKEND"):
        create_node_app()


def test_default_backend_is_the_real_cluster_and_refuses_incomplete_config(monkeypatch):
    for var in ("STORM_API_BACKEND", "STORM_META_PEERS", "STORM_META_ENDPOINTS",
                "STORM_STORE_PEERS", "STORM_TOKEN_CLIENT"):
        monkeypatch.delenv(var, raising=False)
    with pytest.raises(RuntimeError, match="STORM_META_PEERS"):
        create_node_app()


def test_node_app_rejects_unknown_backend(monkeypatch):
    monkeypatch.setenv("STORM_API_BACKEND", "magia")
    with pytest.raises(RuntimeError, match="inválido"):
        create_node_app()
