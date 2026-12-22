import time

import pytest

from storm.infrastructure.cluster.meta_client import (
    Endpoint,
    MetaClient,
    MetaError,
    MetaUnavailable,
    parse_peers,
)
from fake_meta import FakeMeta

JOB = {"id": "j1", "dataset_id": "d1", "algorithm": "mlp", "params": {}}
DATASET = {"id": "d1", "name": "iris", "path": "iris.csv", "format": "csv", "size_bytes": 3}


@pytest.fixture
def meta():
    m = FakeMeta(n=3)
    yield m
    m.close()


def client(meta: FakeMeta, **kw) -> MetaClient:
    kw.setdefault("attempt_timeout_s", 0.3)
    kw.setdefault("deadline_s", 1.5)
    kw.setdefault("pause_s", 0.02)
    return MetaClient(parse_peers(meta.peers(), "n0"), "tok", **kw)


def nodes_called(meta: FakeMeta) -> list[int]:
    return [n for n, _, _ in meta.calls]


def test_parse_peers_puts_self_first_then_sorted():
    eps = parse_peers("n3=h3:1,n1=h1:1,n2=h2:1", "n2")
    assert [e.node_id for e in eps] == ["n2", "n1", "n3"]
    assert parse_peers("a:1,b:2") == [Endpoint("a:1", "a:1"), Endpoint("b:2", "b:2")]


def test_finds_leader_through_not_leader_and_remembers_it(meta):
    meta.leader = 2
    c = client(meta)
    c.get("/v1/datasets")
    assert nodes_called(meta) == [0, 1, 2]  # n0 y n1: not_leader; n2: éxito
    meta.calls.clear()
    c.get("/v1/datasets")
    assert nodes_called(meta) == [2]  # recuerda al último con autoridad


def test_leader_change_is_followed(meta):
    meta.leader = 2
    c = client(meta)
    c.get("/v1/datasets")
    meta.leader = 0
    meta.calls.clear()
    c.get("/v1/datasets")
    assert nodes_called(meta) == [2, 0]  # el recordado ya no es líder; prueba el siguiente


def test_dead_node_is_skipped(meta):
    meta.stop(0)
    meta.leader = 1
    c = MetaClient(parse_peers(meta.peers(), "n0"), "tok", deadline_s=1.5)
    # n0 caído (puerto cerrado): el cliente sigue con n1
    status, _ = c.get("/v1/datasets")
    assert status == 200


def test_definitive_4xx_is_not_retried(meta):
    c = client(meta)
    with pytest.raises(MetaError) as e:
        c.get("/v1/jobs/nope")
    assert e.value.status == 404 and e.value.code == "job_not_found"
    assert meta.count("GET", "/v1/jobs/nope") == 1


def test_queue_full_is_definitive_and_creates_nothing(meta):
    meta.queue_max = 0
    c = client(meta)
    c.post("/v1/datasets", DATASET)
    with pytest.raises(MetaError) as e:
        c.post("/v1/jobs", JOB)
    assert e.value.code == "queue_full" and e.value.status == 503
    assert meta.count("POST", "/v1/jobs") == 1  # sin reintentos
    assert meta.jobs == {}


def test_no_quorum_after_apply_retry_with_same_id_creates_one_job(meta):
    """Invariante A1: la respuesta se pierde tras aplicar; el reintento no duplica."""
    c = client(meta)
    c.post("/v1/datasets", DATASET)
    meta.no_quorum_after_apply = 1
    status, data = c.post("/v1/jobs", JOB)
    assert status == 200  # el reintento ve que ya existía
    assert data["id"] == "j1"
    assert len(meta.jobs) == 1
    leader_posts = [c for c in meta.calls if c[0] == 0 and c[1:] == ("POST", "/v1/jobs")]
    assert len(leader_posts) == 2  # aplicó y perdió la respuesta; el reintento no duplicó


def test_no_quorum_before_apply_retries_until_it_works(meta):
    c = client(meta)
    c.post("/v1/datasets", DATASET)
    meta.no_quorum_before_apply = 3
    status, _ = c.post("/v1/jobs", JOB)
    assert status == 201 and len(meta.jobs) == 1


def test_persistent_no_quorum_write_reports_unknown_outcome(meta):
    c = client(meta, deadline_s=0.4)
    c.post("/v1/datasets", DATASET)
    meta.no_quorum_before_apply = 10_000
    with pytest.raises(MetaUnavailable) as e:
        c.post("/v1/jobs", JOB)
    assert e.value.outcome_unknown is True
    assert "desconocido" in str(e.value)


def test_persistent_no_quorum_read_is_never_unknown(meta):
    c = client(meta, deadline_s=0.3)
    meta.leader = None  # no hay líder: todos responden not_leader
    with pytest.raises(MetaUnavailable) as e:
        c.get("/v1/datasets")
    assert e.value.outcome_unknown is False


def test_no_leader_write_is_known_not_applied(meta):
    c = client(meta, deadline_s=0.3)
    meta.leader = None
    with pytest.raises(MetaUnavailable) as e:
        c.post("/v1/datasets", DATASET)
    assert e.value.outcome_unknown is False  # not_leader jamás aplica
    assert meta.datasets == {}


def test_hung_leader_times_out_and_write_is_unknown(meta):
    meta.hang[0] = 2.0
    c = client(meta, attempt_timeout_s=0.1, deadline_s=0.5)
    started = time.monotonic()
    with pytest.raises(MetaUnavailable) as e:
        c.post("/v1/datasets", DATASET)
    assert time.monotonic() - started < 1.5  # respeta el plazo
    assert e.value.outcome_unknown is True


def test_deadline_is_counted_with_injected_clock():
    """Sin red ni esperas reales: el plazo se agota por el reloj inyectado."""
    now = [0.0]
    c = MetaClient(
        [Endpoint("n0", "127.0.0.1:1")],  # puerto cerrado: ConnectionRefused
        None,
        deadline_s=5.0,
        pause_s=0.2,
        monotonic=lambda: now[0],
        sleep=lambda s: now.__setitem__(0, now[0] + s),
    )
    with pytest.raises(MetaUnavailable):
        c.get("/v1/datasets")
    assert 5.0 <= now[0] <= 5.0 + 1e-9  # ni más ni menos que el plazo


def test_token_is_sent_and_rejection_is_definitive(meta):
    bad = MetaClient(parse_peers(meta.peers(), "n0"), "otro", deadline_s=1.0)
    with pytest.raises(MetaError) as e:
        bad.get("/v1/datasets")
    assert e.value.status == 401
