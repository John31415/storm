"""`Idempotency-Key` opcional en POST /jobs (docs/API_REMOTA.md §7). Aditivo: v1 intacto."""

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
    client = TestClient(
        create_app(Settings(database_url="sqlite://", datasets_root=str(root)), cluster.ports())
    )
    ds = client.post("/datasets", json={"name": "auto-mpg", "path": "mpg.csv"}).json()
    return client, ds


def body(ds, **kw):
    return {"dataset_id": ds["id"], "algorithm": "linear_regression", "target": "mpg", **kw}


def test_same_key_same_body_returns_the_same_job_and_creates_one(env):
    client, ds = env
    h = {"Idempotency-Key": "pedido-1"}
    first = client.post("/jobs", json=body(ds), headers=h)
    second = client.post("/jobs", json=body(ds), headers=h)
    assert first.status_code == second.status_code == 201
    assert first.json()["id"] == second.json()["id"]
    assert len(client.get("/jobs").json()) == 1


def test_same_key_different_body_is_a_conflict(env):
    client, ds = env
    h = {"Idempotency-Key": "pedido-2"}
    client.post("/jobs", json=body(ds), headers=h)
    other = client.post("/jobs", json=body(ds, params={"test_size": 0.3}), headers=h)
    assert other.status_code == 409
    assert other.json()["error"] == "idempotency_key_conflict"
    assert len(client.get("/jobs").json()) == 1


def test_different_keys_make_different_jobs(env):
    client, ds = env
    a = client.post("/jobs", json=body(ds), headers={"Idempotency-Key": "a"}).json()["id"]
    b = client.post("/jobs", json=body(ds), headers={"Idempotency-Key": "b"}).json()["id"]
    assert a != b


def test_without_the_header_behaviour_is_v1(env):
    client, ds = env
    ids = {client.post("/jobs", json=body(ds)).json()["id"] for _ in range(3)}
    assert len(ids) == 3  # sin clave, cada POST es un job nuevo (como en v1)


@pytest.mark.parametrize("key", ["", "   ", "x" * 201])
def test_invalid_key_is_422(env, key):
    client, ds = env
    r = client.post("/jobs", json=body(ds), headers={"Idempotency-Key": key})
    assert r.status_code == 422 and r.json()["error"] == "invalid_job_params"


def test_key_derives_the_same_job_id_on_any_node(tmp_path):
    """El id sale de la clave: dos `api` distintos coinciden sin hablar entre sí."""
    ids = []
    for n in range(2):
        root = tmp_path / f"d{n}"
        root.mkdir()
        (root / "mpg.csv").write_bytes(b"a,b\n1,2\n")
        c = TestClient(create_app(Settings(database_url="sqlite://", datasets_root=str(root)),
                                  FakeCluster().ports()))
        ds = c.post("/datasets", json={"name": "x", "path": "mpg.csv"}).json()
        ids.append(c.post("/jobs", json=body(ds), headers={"Idempotency-Key": "k"}).json()["id"])
    assert ids[0] == ids[1]
