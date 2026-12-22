"""La API pública completa montada con `build_cluster` sobre `meta` y `store` falsos.

Comprueba el contrato v1 de extremo a extremo por el camino REAL de composición (settings ->
clientes HTTP) y las respuestas ante fallos, incluidos dobles fallos (docs/API_REMOTA.md §9).
"""

import joblib
import pandas as pd
import pytest
from fastapi.testclient import TestClient
from sklearn.linear_model import LinearRegression

from fake_meta import FakeMeta
from fake_store import FakeStores
from storm.api.app import create_app
from storm.api.settings import Settings
from storm.infrastructure.cluster.remote_cluster import ClusterConfigError, build_cluster


@pytest.fixture
def world(tmp_path):
    meta, stores = FakeMeta(n=3), FakeStores()
    seed = tmp_path / "seed"
    seed.mkdir()
    (seed / "iris.csv").write_text("a,b\n1,2\n3,4\n")
    settings = Settings(
        database_url="sqlite://",
        datasets_root=str(tmp_path / "unused"),
        artifacts_root=str(tmp_path / "artifacts"),
        datasets_source=str(seed),
        node_id="n1",
        meta_peers=meta.peers(),
        store_peers=",".join(f"{i}={a}" for i, a in stores.peers.items()),
        token_client="tok",
        meta_timeout_ms=300,
        meta_deadline_ms=800,
        store_transfer_ms=2000,
        store_deadline_ms=1500,
        store_retry_ms=20,
        active_ttl_ms=1000,
        active_stale_max_ms=30000,
    )
    client = TestClient(create_app(settings, build_cluster(settings)))
    yield client, meta, stores, settings
    meta.close()
    stores.close()


def make_model(world, version=1, active=False):
    client, meta, stores, settings = world
    from storm.infrastructure.cluster.replica_client import ReplicaClient, parse_store_peers

    replicas = ReplicaClient("n1", parse_store_peers(settings.store_peers), "tok",
                             transfer_s=2, deadline_s=1.5, retry_s=0.02)
    src = settings.artifacts_root + f"-src{version}.joblib"
    X = pd.DataFrame({"a": [1.0, 2.0, 3.0, 4.0], "b": [0.0, 1.0, 0.0, 1.0]})
    joblib.dump({"model": LinearRegression().fit(X, [2 * a + b for a, b in zip(X["a"], X["b"])]),
                 "features": ["a", "b"], "target": "y"}, src)
    ref = replicas.put(f"models/job-{version}/1/model.joblib", src)
    return meta.add_model("iris-lr", version, f"job-{version}", active=active,
                          artifact={"key": ref.key, "checksum": ref.checksum,
                                    "size": ref.size, "replicas": list(ref.replicas)})


def register(client, name="iris"):
    return client.post("/datasets", json={"name": name, "path": "iris.csv"})


def test_v1_flow_dataset_job_model_inference(world):
    client, meta, stores, _ = world
    r = register(client)
    assert r.status_code == 201
    ds = r.json()
    assert set(ds) == {"id", "name", "path", "format", "size_bytes", "created_at"}  # v1 intacto
    assert len(stores.holders(f"datasets/{ds['id']}/data")) == 3
    assert client.get(f"/datasets/{ds['id']}").json()["name"] == "iris"

    j = client.post("/jobs", json={"dataset_id": ds["id"], "algorithm": "kmeans"})
    assert j.status_code == 201 and j.json()["status"] == "PENDING"
    assert client.get(f"/jobs/{j.json()['id']}").json() == j.json()  # POST y GET coinciden

    mid = make_model(world)
    listed = client.get("/models", params={"name": "iris-lr"}).json()
    assert listed[0]["algorithm"] == "mlp" and meta.count("GET", "/v1/jobs/") == 1  # sin N+1
    assert client.post(f"/models/{mid}/deploy").status_code == 200
    pred = client.post(f"/inference/{mid}", json={"features": {"a": 5.0, "b": 1.0}})
    assert pred.status_code == 200 and pred.json()["prediction"] == pytest.approx(11.0)
    assert client.get("/inference/stats").json()["global"]["total"] == 1


def test_missing_job_and_dataset_keep_v1_errors(world):
    client, *_ = world
    assert client.get("/jobs/nope").status_code == 404
    assert client.get("/jobs/nope").json()["error"] == "job_not_found"
    assert client.get("/datasets/nope").json()["error"] == "dataset_not_found"
    assert register(client).status_code == 201
    dup = register(client)
    assert dup.status_code == 409 and dup.json()["error"] == "dataset_already_exists"


def test_queue_full_is_submission_failed_and_creates_no_job(world):
    client, meta, *_ = world
    ds = register(client).json()
    meta.queue_max = 0
    r = client.post("/jobs", json={"dataset_id": ds["id"], "algorithm": "kmeans"})
    assert r.status_code == 503 and r.json()["error"] == "submission_failed"
    assert meta.jobs == {}
    assert client.get(f"/jobs/{r.json()['job_id']}").status_code == 404


def test_lost_response_then_unknown_outcome_job_may_exist(world):
    client, meta, *_ = world
    ds = register(client).json()
    meta.no_quorum_after_apply = 10_000  # aplica siempre, nunca confirma
    r = client.post("/jobs", json={"dataset_id": ds["id"], "algorithm": "kmeans"})
    assert r.status_code == 503 and r.json()["error"] == "submission_failed"
    assert "desconocido" in r.json()["detail"]
    meta.no_quorum_after_apply = 0
    assert client.get(f"/jobs/{r.json()['job_id']}").status_code == 200  # el job SÍ existe


def test_idempotency_key_makes_a_lost_response_safe_end_to_end(world):
    client, meta, *_ = world
    ds = register(client).json()
    h = {"Idempotency-Key": "k-1"}
    meta.no_quorum_after_apply = 10_000
    first = client.post("/jobs", json={"dataset_id": ds["id"], "algorithm": "kmeans"}, headers=h)
    assert first.status_code == 503  # el cliente no vio la respuesta
    meta.no_quorum_after_apply = 0
    retry = client.post("/jobs", json={"dataset_id": ds["id"], "algorithm": "kmeans"}, headers=h)
    assert retry.status_code == 201 and retry.json()["id"] == first.json()["job_id"]
    assert len(meta.jobs) == 1  # F8: reintento tras respuesta perdida, un solo job


def test_leaderless_meta_is_503_cluster_unavailable_on_reads_and_writes(world):
    client, meta, *_ = world
    meta.leader = None
    for r in (client.get("/jobs"), client.get("/models"), client.get("/workers"), register(client)):
        assert r.status_code == 503 and r.json()["error"] == "cluster_unavailable"


def test_meta_leader_change_is_transparent_to_the_client(world):
    client, meta, *_ = world
    register(client)
    meta.leader = 2
    assert client.get("/datasets").status_code == 200
    meta.leader = 1
    assert client.get("/datasets").status_code == 200


def test_register_with_too_few_stores_is_dataset_upload_failed(world):
    client, meta, stores, _ = world
    for n in ("n3", "n4", "n5"):
        stores.stop(n)
    r = register(client)
    assert r.status_code == 503 and r.json()["error"] == "dataset_upload_failed"
    assert meta.datasets == {}


def test_double_failure_meta_node_and_two_stores_api_keeps_working(world):
    """Nivel 2: cae un `meta` (el líder) y dos `store`; registrar, desplegar e inferir siguen."""
    client, meta, stores, _ = world
    mid = make_model(world)  # artefacto subido antes del fallo
    meta.stop(0)  # el líder cae
    meta.leader = 1  # la «elección» elige otro
    stores.stop("n2")
    stores.stop("n5")
    assert register(client).status_code == 201
    assert client.post(f"/models/{mid}/deploy").status_code == 200
    r = client.post(f"/inference/{mid}", json={"features": {"a": 1.0, "b": 0.0}})
    assert r.status_code == 200


def _client_with(world, **overrides):
    import dataclasses

    _, _, _, settings = world
    cfg = dataclasses.replace(settings, **overrides)
    return TestClient(create_app(cfg, build_cluster(cfg)))


def test_inference_survives_meta_outage_only_through_stale_if_error(world):
    """TTL=0 fuerza la lectura a `meta` en cada petición: lo que sirve entonces es la ventana."""
    _, meta, *_ = world
    mid = make_model(world)
    client = _client_with(world, active_ttl_ms=0, active_stale_max_ms=30000)
    assert client.post(f"/models/{mid}/deploy").status_code == 200
    meta.leader = None  # sin quórum
    r = client.post(f"/inference/{mid}", json={"features": {"a": 2.0, "b": 1.0}})
    assert r.status_code == 200  # sirve el puntero conocido (obsolescencia declarada)


def test_inference_fails_with_503_when_stale_window_is_disabled(world):
    _, meta, *_ = world
    mid = make_model(world)
    client = _client_with(world, active_ttl_ms=0, active_stale_max_ms=0)
    assert client.post(f"/models/{mid}/deploy").status_code == 200
    meta.leader = None
    r = client.post(f"/inference/{mid}", json={"features": {"a": 2.0, "b": 1.0}})
    assert r.status_code == 503 and r.json()["error"] == "cluster_unavailable"


def test_deploy_with_all_replicas_down_is_503_and_active_unchanged(world):
    client, meta, stores, _ = world
    old = make_model(world, version=1, active=True)
    new = make_model(world, version=2)
    for node in meta.models[new]["artifact"]["replicas"]:
        stores.stop(node)
    r = client.post(f"/models/{new}/deploy")
    assert r.status_code == 503 and r.json()["error"] == "model_artifact_unavailable"
    assert meta.models[old]["is_active"] and not meta.models[new]["is_active"]


def test_build_cluster_refuses_incomplete_configuration(tmp_path):
    with pytest.raises(ClusterConfigError, match="STORM_META_PEERS"):
        build_cluster(Settings(store_peers="n1=n1:7002", token_client="t"))
    with pytest.raises(ClusterConfigError, match="STORM_STORE_PEERS"):
        build_cluster(Settings(meta_peers="n1=n1:7001", token_client="t"))
    with pytest.raises(ClusterConfigError, match="STORM_TOKEN_CLIENT"):
        build_cluster(Settings(meta_peers="n1=n1:7001", store_peers="n1=n1:7002"))
    with pytest.raises(ClusterConfigError, match="RF"):
        build_cluster(Settings(meta_peers="n1=n1:7001", store_peers="n1=n1:7002,n2=n2:7002",
                               token_client="t", store_rf=3))
