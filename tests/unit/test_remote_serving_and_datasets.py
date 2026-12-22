"""Artefactos y datasets a través de `meta` y `store` falsos (docs/API_REMOTA.md §4-§5)."""

import joblib
import pandas as pd
import pytest
from sklearn.linear_model import LinearRegression

from fake_meta import FakeMeta
from fake_store import FakeStores
from storm.application.interfaces.artifact_store import ArtifactNotFound
from storm.application.interfaces.cluster import ClusterUnavailable
from storm.application.interfaces.dataset_blobs import DatasetUploadFailed
from storm.application.interfaces.dataset_repository import DatasetAlreadyExists
from storm.application.interfaces.model_loader import ArtifactUnavailable
from storm.application.services.dataset_service import DatasetService
from storm.application.services.deployment_service import DeploymentService
from storm.domain.model import ArtifactRef
from storm.infrastructure.cluster.meta_client import MetaClient, parse_peers
from storm.infrastructure.cluster.remote import RemoteDatasetRepository, RemoteModelRepository
from storm.infrastructure.cluster.remote_artifacts import (
    RemoteArtifactStore,
    ReplicaDatasetBlobStore,
)
from storm.infrastructure.cluster.replica_client import ReplicaClient
from storm.serving.joblib_loader import JoblibModelLoader

KEY = "models/job-1/1/model.joblib"


@pytest.fixture
def env(tmp_path):
    meta, stores = FakeMeta(n=3), FakeStores()
    mc = MetaClient(parse_peers(meta.peers(), "n0"), "tok",
                    attempt_timeout_s=0.3, deadline_s=1.0, pause_s=0.02)
    replicas = ReplicaClient("n1", stores.peers, "tok", transfer_s=2, deadline_s=1.5, retry_s=0.02)
    yield meta, stores, mc, replicas, tmp_path
    meta.close()
    stores.close()


def make_bundle(path):
    X = pd.DataFrame({"a": [1.0, 2.0, 3.0, 4.0], "b": [0.0, 1.0, 0.0, 1.0]})
    model = LinearRegression().fit(X, [2 * a + b for a, b in zip(X["a"], X["b"])])
    joblib.dump({"model": model, "features": ["a", "b"], "target": "y"}, path)


def register_model(env, active=False, name="iris-mlp", version=1):
    """Un artefacto real subido a 3 `store` (como haría el worker) y registrado en `meta`."""
    meta, _, _, replicas, tmp = env
    src = tmp / f"bundle-{version}.joblib"
    make_bundle(src)
    key = f"models/job-{version}/1/model.joblib"
    ref = replicas.put(key, src)
    mid = meta.add_model(name, version, f"job-{version}", active=active,
                         artifact={"key": ref.key, "checksum": ref.checksum,
                                   "size": ref.size, "replicas": list(ref.replicas)})
    return mid, ref


def deployment(env) -> DeploymentService:
    _, _, mc, replicas, tmp = env
    store = RemoteArtifactStore(replicas, tmp / "cache")
    return DeploymentService(RemoteModelRepository(mc), JoblibModelLoader(store))


def test_deploy_loads_from_a_replica_and_activates(env):
    meta = env[0]
    mid, _ = register_model(env)
    svc = deployment(env)
    svc.deploy(mid)
    assert meta.models[mid]["is_active"]
    _, loaded = svc.get_loaded(mid)
    assert loaded.predict({"a": 5.0, "b": 1.0}) == pytest.approx(11.0)


def test_deploy_with_all_replicas_down_keeps_the_previous_active(env):
    """Invariante A3: si el artefacto no carga, `meta` ni se entera."""
    meta, stores, *_ = env
    old, _ = register_model(env, active=True, version=1)
    new, ref = register_model(env, active=False, version=2)
    for node in ref.replicas:
        stores.stop(node)
    # sin copia alcanzable: los 5 `store` siguen en la lista, 3 de ellos caídos
    with pytest.raises(ArtifactUnavailable):
        deployment(env).deploy(new)
    assert meta.count("POST", "/v1/models") == 0
    assert meta.models[old]["is_active"] and not meta.models[new]["is_active"]


def test_artifact_with_wrong_registered_checksum_is_never_loaded(env):
    """Invariante A2: el checksum manda el de `meta`, no el que diga el `store`."""
    meta, *_ , tmp = env
    mid, ref = register_model(env)
    meta.models[mid]["artifact"]["checksum"] = "sha256:" + "00" * 32
    with pytest.raises(ArtifactUnavailable):
        deployment(env).deploy(mid)
    assert list((tmp / "cache").glob("*")) == []  # nada sin verificar queda en caché
    assert not meta.models[mid]["is_active"]


def test_fetch_rejects_a_malformed_checksum(env):
    _, _, _, replicas, tmp = env
    store = RemoteArtifactStore(replicas, tmp / "cache")
    with pytest.raises(ArtifactNotFound):
        store.fetch(ArtifactRef(key=KEY, checksum="md5:abc", size=1))


def test_fetch_is_cached_by_content(env):
    _, stores, _, replicas, tmp = env
    _, ref = register_model(env)
    store = RemoteArtifactStore(replicas, tmp / "cache")
    first = store.fetch(ref)
    stores.log.clear()
    assert store.fetch(ref) == first
    assert stores.log == []  # segunda vez sin tráfico


# --- registro de datasets ----------------------------------------------------


def dataset_service(env) -> DatasetService:
    _, _, mc, replicas, tmp = env
    root = tmp / "seed"
    root.mkdir(exist_ok=True)
    (root / "iris.csv").write_text("a,b\n1,2\n3,4\n")
    return DatasetService(RemoteDatasetRepository(mc), root, ReplicaDatasetBlobStore(replicas))


def test_register_uploads_three_copies_then_registers_them(env):
    meta, stores, *_ = env
    ds = dataset_service(env).register("iris", "iris.csv")
    key = f"datasets/{ds.id}/data"
    assert ds.blob_key == key and len(ds.replicas) == 3
    assert sorted(stores.holders(key)) == sorted(ds.replicas)
    assert sorted(meta.datasets[ds.id]["replicas"]) == sorted(ds.replicas)  # lo que se subió
    assert meta.datasets[ds.id]["checksum"] == ds.checksum


def test_register_with_fewer_than_three_stores_registers_nothing(env):
    meta, stores, *_ = env
    for node in ("n3", "n4", "n5"):
        stores.stop(node)
    with pytest.raises(DatasetUploadFailed):
        dataset_service(env).register("iris", "iris.csv")
    assert meta.datasets == {}  # nunca se registra algo sin sus 3 réplicas (A7)


def test_register_survives_any_two_stores_down(env):
    meta, stores, *_ = env
    stores.stop("n2")
    stores.stop("n5")
    ds = dataset_service(env).register("iris", "iris.csv")
    assert set(ds.replicas) == {"n1", "n3", "n4"} and ds.id in meta.datasets


def test_duplicate_name_is_rejected_before_uploading(env):
    _, stores, *_ = env
    svc = dataset_service(env)
    svc.register("iris", "iris.csv")
    stores.log.clear()
    with pytest.raises(DatasetAlreadyExists):
        svc.register("iris", "iris.csv")
    assert [e for e in stores.log if e[1] == "PUT"] == []


def test_meta_failing_after_upload_leaves_an_orphan_blob_and_no_dataset(env):
    meta, stores, *_ = env
    meta.no_quorum_before_apply = 10_000  # el pre-chequeo (lectura) pasa; el registro (escritura) no
    with pytest.raises(ClusterUnavailable):
        dataset_service(env).register("iris", "iris.csv")
    assert meta.datasets == {}
    held = {k for n in stores.ids for k in stores.blobs[n] if k.startswith("datasets/")}
    assert len(held) == 1  # huérfano: lo limpiará el reconciliador a los 10 min


def test_leaderless_meta_fails_before_uploading_anything(env):
    meta, stores, *_ = env
    meta.leader = None
    with pytest.raises(ClusterUnavailable):
        dataset_service(env).register("iris", "iris.csv")
    assert [e for e in stores.log if e[1] == "PUT"] == []  # el pre-chequeo evita el huérfano


def test_lost_response_on_register_does_not_duplicate(env):
    meta, *_ = env
    meta.no_quorum_after_apply = 1
    ds = dataset_service(env).register("iris", "iris.csv")
    assert list(meta.datasets) == [ds.id]
