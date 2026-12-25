"""El instrumento del Bloque 5 se prueba antes de usarlo (lección de B2-B4)."""

import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts" / "experiments"))

import api_lib as L  # noqa: E402


def test_percentiles_match_server_nearest_rank():
    assert L.pct([], 0.5) is None
    assert L.pct([10, 20, 30, 40], 0.5) == 20  # ceil(0.5*4)=2 -> 2.º
    assert L.pct(list(range(1, 101)), 0.95) == 95
    assert L.summarize([5.0])["max"] == 5.0 and L.summarize([])["n"] == 0


def test_parse_iso_ms_accepts_go_nanoseconds():
    assert L.parse_iso_ms("2026-12-22T01:54:59.709800123Z") == L.parse_iso_ms("2026-12-22T01:54:59.709800Z")
    assert L.parse_iso_ms(None) is None
    assert L.parse_iso_ms("2026-12-22T01:55:00Z") - L.parse_iso_ms("2026-12-22T01:54:59Z") == 1000


def test_expected_job_id_matches_the_api_derivation():
    from storm.application.services.job_service import _IDEMPOTENCY_NS
    from uuid import uuid5

    assert L.IDEMPOTENCY_NS == _IDEMPOTENCY_NS
    assert L.expected_job_id("k") == str(uuid5(_IDEMPOTENCY_NS, "k"))


def test_parse_missing_features_from_the_api_detail():
    d = "faltan: ['cylinders', 'weight']; sobran: []"
    assert L.parse_missing_features(d) == ["cylinders", "weight"]
    assert L.parse_missing_features("otra cosa") == []


# --- verificador «exactamente una vez» --------------------------------------------------------


def test_exactly_once_clean_run_has_no_violations():
    r = L.exactly_once({"a", "b"}, {"a", "b"}, ["a", "b"])
    assert L.violations(r) == 0


def test_exactly_once_positive_controls_detect_each_violation():
    """Control positivo: el verificador DEBE ver cada defecto, si no no prueba nada."""
    assert L.exactly_once({"a"}, {"a"}, [])["lost"] == ["a"]
    assert L.exactly_once({"a"}, {"a"}, ["a", "a"])["duplicated"] == ["a"]
    assert L.exactly_once({"a"}, {"a"}, ["a", "zz"])["phantom"] == ["zz"]
    assert L.exactly_once({"a"}, {"a"}, ["a", "zz"], known_other={"zz"})["phantom"] == []


def test_a_failed_attempt_that_exists_is_an_unknown_outcome_not_a_phantom():
    r = L.exactly_once({"a", "b"}, {"a"}, ["a", "b"])  # b: POST fallido pero SÍ se aplicó
    assert r["phantom"] == [] and r["unknown_resolved_present"] == ["b"]
    assert L.violations(r) == 0


# --- cliente con failover ---------------------------------------------------------------------


def fake_req(script):
    calls = []

    def req(method, url, body=None, headers=None, timeout=30, token=None):
        port = int(url.split("localhost:")[1].split("/")[0])
        calls.append(port - 8000)
        return script(port - 8000)

    return req, calls


def test_failover_skips_dead_nodes_and_remembers_the_good_one():
    dead = {1, 2}
    req, calls = fake_req(lambda n: L.Resp(0, err="ConnectionRefusedError") if n in dead
                          else L.Resp(200, {"ok": 1}, ms=3))
    fo = L.Failover(start=1, req=req)
    op = fo.call("GET", "/jobs")
    assert op.ok and op.node == 3 and op.tries == 3 and calls == [1, 2, 3]
    calls.clear()
    assert fo.call("GET", "/jobs").tries == 1 and calls == [3]  # ya no vuelve a los muertos


def test_failover_does_not_retry_a_declared_503():
    req, calls = fake_req(lambda n: L.Resp(503, {"error": "cluster_unavailable"}, ms=5000))
    op = L.Failover(start=1, req=req).call("GET", "/jobs")
    assert not op.ok and op.status == 503 and calls == [1]  # fallo visible, sin saltar de nodo


def test_failover_gives_up_after_the_overall_deadline_with_injected_clock():
    now = [0.0]
    req, calls = fake_req(lambda n: L.Resp(0, err="x"))
    fo = L.Failover(req=req, overall=2.0, pause=0.5, clock=lambda: now[0],
                    sleep=lambda s: now.__setitem__(0, now[0] + s))
    op = fo.call("GET", "/jobs")
    assert not op.ok and op.status == 0 and len(calls) == 5 * 5  # 5 rondas de 5 nodos (0,0.5,..,2.0)


def test_pinned_client_to_dead_node_sees_only_failures_positive_control():
    req, _ = fake_req(lambda n: L.Resp(0, err="x"))
    fo = L.Failover(nodes=[5], req=req, overall=0.0)
    ops = [fo.call("GET", "/jobs") for _ in range(10)]
    assert all(not o.ok for o in ops) and L.load_report(ops)["failed"] == 10


# --- failover ante 503 (Bloque 6, H6-4) --------------------------------------------------------


def minority(n):
    """El nodo 1 está en la minoría de una partición; el resto, sano."""
    return L.Resp(503, {"error": "cluster_unavailable"}) if n == 1 else L.Resp(200, {"ok": 1})


def test_503_failover_leaves_the_minority_node_and_stays_away():
    req, calls = fake_req(minority)
    fo = L.Failover(start=1, req=req, failover_503=True)
    op = fo.call("GET", "/jobs")
    assert op.ok and op.node == 2 and calls == [1, 2]
    calls.clear()
    assert fo.call("GET", "/jobs").ok and calls == [2]


@pytest.mark.parametrize("method,path,headers,expected", [
    ("GET", "/models", None, [1, 2]),
    ("POST", "/jobs", {"Idempotency-Key": "k"}, [1, 2]),
    ("POST", "/jobs", None, [1]),  # sin clave: un reintento podría duplicar
    ("POST", "/jobs", {"Idempotency-Key": ""}, [1]),
    ("POST", "/datasets", None, [1, 2]),
    ("POST", "/models/abc/deploy", None, [1, 2]),
    ("POST", "/inference/abc", None, [1, 2]),
    ("DELETE", "/jobs", None, [1]),
])
def test_503_failover_only_repeats_safe_requests(method, path, headers, expected):
    req, calls = fake_req(minority)
    L.Failover(start=1, req=req, failover_503=True).call(method, path, {}, headers)
    assert calls == expected


def test_503_failover_is_one_round_when_every_node_refuses():
    req, calls = fake_req(lambda n: L.Resp(503, {"error": "cluster_unavailable"}))
    op = L.Failover(start=1, req=req, failover_503=True).call("GET", "/jobs")
    assert not op.ok and op.status == 503 and calls == [1, 2, 3, 4, 5]


def test_503_failover_respects_the_overall_deadline():
    now = [0.0]

    def slow(n):
        now[0] += 5.0  # cada minoría tarda el plazo de meta en contestar
        return L.Resp(503, {"error": "cluster_unavailable"})

    req, calls = fake_req(slow)
    op = L.Failover(start=1, req=req, failover_503=True, overall=10.0,
                    clock=lambda: now[0]).call("GET", "/jobs")
    assert calls == [1, 2] and op.status == 503


def test_503_failover_ignores_errors_that_are_not_about_this_node():
    for status, code in [(503, "other"), (409, "cluster_unavailable"), (500, "inference_failed")]:
        req, calls = fake_req(lambda n: L.Resp(status, {"error": code}))
        L.Failover(start=1, req=req, failover_503=True).call("GET", "/jobs")
        assert calls == [1]


def test_503_then_dead_nodes_still_reports_the_503():
    req, calls = fake_req(lambda n: L.Resp(503, {"error": "cluster_unavailable"}) if n == 1
                          else L.Resp(0, err="x"))
    op = L.Failover(start=1, req=req, failover_503=True).call("GET", "/jobs")
    assert op.status == 503 and op.node == 1 and calls == [1, 2, 3, 4, 5]


# --- generador de carga -----------------------------------------------------------------------


class FakeFo:
    def __init__(self):
        self.calls = []
        self.lock = __import__("threading").Lock()

    def call(self, method, path, body=None, headers=None, kind="", ok_codes=(200, 201, 204)):
        with self.lock:
            self.calls.append((method, path, headers))
        return L.Op(kind, L.now_ms(), L.now_ms(), 1.0, 201 if method == "POST" else 200, 1, 1,
                    True, [(1, 200, 1.0)])


def test_load_posts_keyed_jobs_and_derives_the_expected_ids():
    fo = FakeFo()
    load = L.Load(fo, "ds", post_every=0.02, read_every=0.01)
    load.start()
    time.sleep(0.25)
    load.stop()
    posts = [c for c in fo.calls if c[0] == "POST"]
    assert len(posts) >= 3 and load.accepted == set(load.attempted)
    for jid, key in load.attempted.items():
        assert jid == L.expected_job_id(key)
    assert all(c[2]["Idempotency-Key"] for c in posts)
    assert any(c[1].startswith("/jobs/") for c in fo.calls)  # lee el último job aceptado


def test_load_report_window_and_status0_attempts():
    ops = [
        L.Op("read", 1000, 1100, 100, 200, 1, 1, True, [(1, 200, 100)]),
        L.Op("read", 5000, 7500, 2500, 200, 2, 2, True, [(1, 0, 20), (2, 200, 2480)]),
        L.Op("post", 30000, 30100, 100, 503, 1, 1, False, [(1, 503, 100)]),
    ]
    rep = L.load_report(ops, fault_ms=5000)
    assert rep["failed"] == 1 and rep["retried_ops"] == 1
    assert rep["window_max_ms"] == 2500 and rep["status0_attempt_ms"]["p95"] == 20


# --- las predicciones del arnés son EXACTAMENTE las del documento --------------------------------


def test_harness_predictions_match_the_prediction_document():
    """Los rangos viven en el arnés y el documento los explica: los IDs deben coincidir 1 a 1
    (y los rangos numéricos de cada tabla se contrastan a mano al commitear)."""
    import re
    import api_experiments as E

    doc = (Path(__file__).resolve().parents[2] / "docs" / "EXPERIMENTOS_BLOQUE_5.md").read_text()
    in_doc = set(re.findall(r"\|\s*(P[0-9]\.[0-9]+|Pd\.[0-9]+|PC\.[0-9]+)\s*\|", doc))
    assert in_doc == set(E.PRED), (in_doc ^ set(E.PRED))


def test_every_scenario_is_registered_and_judges_only_known_ids():
    import inspect
    import re
    import api_experiments as E

    src = inspect.getsource(E)
    used = set(re.findall(r'"(P[0-9]\.[0-9]+|Pd\.[0-9]+|PC\.[0-9]+)', src))  # llamadas Y diccionarios
    assert used <= set(E.PRED), used - set(E.PRED)
    assert set(E.SCENARIOS) == {"control", "a0", "a1", "a2", "a3", "a3d", "d1", "d2", "d3", "d4", "a5", "a6", "a7"}
    for pm in (E.dpm("D1"),):
        assert {v.split("[")[0] for v in pm.values()} <= set(E.PRED)
