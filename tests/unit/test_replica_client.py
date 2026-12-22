import hashlib
import itertools
import json
from pathlib import Path

import pytest

from fake_store import FakeStores
from storm.infrastructure.cluster.replica_client import (
    BlobConflict,
    BlobUnavailable,
    InvalidBlobKey,
    ReplicaClient,
    ReplicasInsufficient,
    file_sum,
    parse_store_peers,
    valid_key,
)

VECTORS = Path(__file__).resolve().parents[2] / "testdata" / "order_vectors.json"
KEY = "models/job-1/1/model.joblib"
NODES = ["n1", "n2", "n3", "n4", "n5"]


@pytest.fixture
def stores():
    s = FakeStores()
    yield s
    s.close()


def client(stores, self_id="n1", **kw) -> ReplicaClient:
    kw.setdefault("transfer_s", 2.0)
    kw.setdefault("deadline_s", 3.0)
    kw.setdefault("retry_s", 0.02)
    return ReplicaClient(self_id, stores.peers, "tok", **kw)


@pytest.fixture
def blob(tmp_path) -> Path:
    p = tmp_path / "model.joblib"
    p.write_bytes(b"model-bytes-" * 1000)
    return p


def test_order_matches_shared_vectors_with_go():
    v = json.loads(VECTORS.read_text())
    peers = {i: f"{i}:7002" for i in v["peers"]}
    for case in v["cases"]:
        c = ReplicaClient(case["self"], peers, None, rf=3)
        assert c.order(case["key"]) == case["order"], case


def test_order_puts_self_first_and_covers_all_nodes_once(stores):
    order = client(stores, "n3").order(KEY)
    assert order[0] == "n3" and sorted(order) == NODES


def test_key_validation():
    assert valid_key("datasets/abc-1/data") and valid_key(KEY)
    for bad in ["", "/a", "a//b", "a/../b", "A/b", "a/.tmp-x", "a/.corrupt-1", "a b", "."]:
        assert not valid_key(bad), bad
    with pytest.raises(InvalidBlobKey):
        client(FakeStores(("n1", "n2", "n3"))).put("../x", __file__)


def test_parse_store_peers():
    assert parse_store_peers("n1=n1:7002, n2=n2:7002") == {"n1": "n1:7002", "n2": "n2:7002"}
    with pytest.raises(ValueError):
        parse_store_peers("n1:7002")


def test_put_writes_exactly_rf_copies_and_reports_them(stores, blob):
    ref = client(stores, "n2").put(KEY, blob)
    assert ref.checksum == file_sum(blob)[0] and ref.size == blob.stat().st_size
    assert len(ref.replicas) == 3 and ref.replicas[0] == "n2"  # el propio primero
    assert sorted(stores.holders(KEY)) == sorted(ref.replicas)  # ni más ni menos


@pytest.mark.parametrize("dead", list(itertools.combinations(NODES, 2)))
def test_put_survives_any_two_failed_stores(stores, blob, dead):
    """Nivel 2 a escala de unidad: cualquiera de los 10 pares de `store` caídos."""
    for node in dead:
        stores.stop(node)
    ref = client(stores, "n1").put(KEY, blob)
    assert len(ref.replicas) == 3 and not set(ref.replicas) & set(dead)
    assert sorted(stores.holders(KEY)) == sorted(ref.replicas)


def test_put_with_three_dead_stores_is_insufficient_and_reports_what_it_got(stores, blob):
    for node in ("n3", "n4", "n5"):
        stores.stop(node)
    with pytest.raises(ReplicasInsufficient) as e:
        client(stores, "n1", deadline_s=0.4).put(KEY, blob)
    assert sorted(e.value.confirmed) == ["n1", "n2"] and e.value.needed == 3


def test_put_retries_a_transient_failure_until_it_works(stores, blob):
    stores.fail_puts["n1"] = 2
    stores.fail_puts["n2"] = 1
    ref = client(stores, "n1").put(KEY, blob)
    assert len(ref.replicas) == 3


def test_put_conflict_is_definitive(stores, blob):
    other = blob.parent / "other"
    other.write_bytes(b"distinto")
    client(stores, "n1").put(KEY, other)  # ocupa la clave con otro contenido
    with pytest.raises(BlobConflict):
        client(stores, "n1").put(KEY, blob)


def test_put_same_content_twice_is_idempotent(stores, blob):
    c = client(stores, "n1")
    first = c.put(KEY, blob)
    second = c.put(KEY, blob)
    assert first.replicas == second.replicas and len(stores.holders(KEY)) == 3


def test_get_tries_registered_replicas_first(stores, blob, tmp_path):
    ref = client(stores, "n1").put(KEY, blob)
    stores.log.clear()
    reader = client(stores, "n5")
    reader.get(KEY, ref.checksum, ref.replicas, tmp_path / "out.bin")
    first_node = stores.log[0][0]
    assert first_node in ref.replicas  # nunca empieza por un nodo sin copia
    assert (tmp_path / "out.bin").read_bytes() == blob.read_bytes()


def test_get_skips_corrupt_replica_and_never_publishes_bad_bytes(stores, blob, tmp_path):
    """Invariante A2: lo que llega al destino coincide SIEMPRE con el checksum registrado."""
    ref = client(stores, "n1").put(KEY, blob)
    reader = client(stores, "n4")
    first_tried = next(i for i in reader.order(KEY) if i in ref.replicas)
    stores.corrupt.add(first_tried)  # justo la que el lector probará primero
    dst = tmp_path / "cache" / "m.bin"
    reader.get(KEY, ref.checksum, ref.replicas, dst)
    assert file_sum(dst)[0] == ref.checksum


def test_get_all_corrupt_leaves_no_file_and_no_partials(stores, blob, tmp_path):
    ref = client(stores, "n1").put(KEY, blob)
    stores.corrupt.update(ref.replicas)
    dst = tmp_path / "cache" / "m.bin"
    with pytest.raises(BlobUnavailable):
        client(stores, "n4").get(KEY, ref.checksum, ref.replicas, dst)
    assert not dst.exists()
    assert list(dst.parent.glob(".part-*")) == []


def test_get_falls_back_to_unregistered_replicas(stores, blob, tmp_path):
    ref = client(stores, "n1").put(KEY, blob)
    for node in ref.replicas:
        stores.stop(node)
    # Una copia extra aparece en un nodo que el registro no menciona (p. ej. tras reparar).
    spare = next(n for n in NODES if n not in ref.replicas)
    stores.blobs[spare][KEY] = blob.read_bytes()
    client(stores, spare).get(KEY, ref.checksum, ref.replicas, tmp_path / "o.bin")
    assert (tmp_path / "o.bin").read_bytes() == blob.read_bytes()


def test_get_cache_hit_does_not_touch_the_network(stores, blob, tmp_path):
    ref = client(stores, "n1").put(KEY, blob)
    dst = tmp_path / "o.bin"
    reader = client(stores, "n1")
    reader.get(KEY, ref.checksum, ref.replicas, dst)
    for node in NODES:
        stores.stop(node)
    reader.get(KEY, ref.checksum, ref.replicas, dst)  # sin red: caché por contenido


def test_get_with_stale_cache_redownloads(stores, blob, tmp_path):
    ref = client(stores, "n1").put(KEY, blob)
    dst = tmp_path / "o.bin"
    dst.write_bytes(b"basura")  # un fichero previo con otro contenido no se acepta
    client(stores, "n1").get(KEY, ref.checksum, ref.replicas, dst)
    assert file_sum(dst)[0] == ref.checksum


def test_get_404_on_registered_but_present_elsewhere(stores, blob, tmp_path):
    ref = client(stores, "n1").put(KEY, blob)
    del stores.blobs[ref.replicas[0]][KEY]  # el registro está desfasado: el blob se perdió allí
    client(stores, "n4").get(KEY, ref.checksum, ref.replicas, tmp_path / "o.bin")
    assert hashlib.sha256((tmp_path / "o.bin").read_bytes()).hexdigest() in ref.checksum
