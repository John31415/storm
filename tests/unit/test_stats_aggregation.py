"""Estadísticas agregadas entre nodos (docs/API_REMOTA.md §8)."""

import json
import random
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from fastapi.testclient import TestClient

from storm.api.app import create_app
from storm.api.settings import Settings
from storm.application.services.inference_stats_service import (
    InferenceStatsService,
    PeerSampleSource,
    Sample,
)
from storm.domain.inference_log import InferenceLog
from storm.infrastructure.cluster.fake_cluster import FakeCluster
from storm.infrastructure.cluster.meta_client import Endpoint
from storm.infrastructure.cluster.peer_stats import HttpPeerSamples


class Logs:
    def __init__(self, rows):
        self.rows = rows

    def list(self):
        return [InferenceLog(m, lat, ok) for m, lat, ok in self.rows]

    def add(self, log): ...


class Peers(PeerSampleSource):
    def __init__(self, rows, missing=()):
        self.rows, self.missing = rows, list(missing)

    def fetch(self):
        return [Sample(m, lat, ok) for m, lat, ok in self.rows], self.missing


def rows(seed, n):
    r = random.Random(seed)
    return [(r.choice("abc"), round(r.uniform(1, 100), 3), r.random() > 0.2) for _ in range(n)]


@pytest.mark.parametrize("seed", range(20))
def test_aggregate_equals_stats_of_the_union(seed):
    """A8: repartir los logs entre N nodos no cambia el resultado (p95 incluido)."""
    r = random.Random(seed)
    allrows = rows(seed, r.randint(0, 60))
    nodes = r.randint(1, 5)
    parts = [[] for _ in range(nodes)]
    for row in allrows:
        parts[r.randrange(nodes)].append(row)
    me, others = parts[0], parts[1:]
    agg = InferenceStatsService(Logs(me), Peers([x for p in others for x in p]))
    single = InferenceStatsService(Logs(allrows))
    assert agg.stats() == single.stats()


def test_single_node_without_peers_is_identical_to_v1():
    data = rows(1, 25)
    assert InferenceStatsService(Logs(data)).stats()["global"]["total"] == 25


def test_missing_peers_are_reported_sorted(tmp_path):
    svc = InferenceStatsService(Logs(rows(2, 5)), Peers([], missing=["n4", "n3"]))
    _, missing = svc.stats_with_missing()
    assert missing == ["n3", "n4"]


def make_app(tmp_path, stats_peers=None, token_node="nodo-tok"):
    root = tmp_path / "d"
    root.mkdir(exist_ok=True)
    app = create_app(
        Settings(database_url="sqlite://", datasets_root=str(root), token_node=token_node,
                 node_id="n1"),
        FakeCluster().ports(),
    )
    if stats_peers is not None:
        app.state.inference_stats_service = InferenceStatsService(
            app.state.inference_stats_service._logs, stats_peers
        )
    return app


def test_stats_route_adds_missing_header_and_keeps_v1_body(tmp_path):
    client = TestClient(make_app(tmp_path, Peers([], missing=["n3"])))
    r = client.get("/inference/stats")
    assert r.status_code == 200 and r.headers["X-Storm-Stats-Missing"] == "n3"
    assert set(r.json()) == {"global", "by_model"}


def test_stats_route_has_no_header_when_everyone_answered(tmp_path):
    client = TestClient(make_app(tmp_path, Peers([])))
    assert "X-Storm-Stats-Missing" not in client.get("/inference/stats").headers


def test_internal_samples_require_the_node_token(tmp_path):
    client = TestClient(make_app(tmp_path))
    assert client.get("/internal/inference/samples").status_code == 401
    bad = client.get("/internal/inference/samples", headers={"Authorization": "Bearer otro"})
    assert bad.status_code == 401 and bad.json()["error"] == "unauthenticated"
    ok = client.get("/internal/inference/samples", headers={"Authorization": "Bearer nodo-tok"})
    assert ok.status_code == 200 and ok.json() == {"node_id": "n1", "samples": []}


def test_internal_samples_do_not_exist_without_a_node_token(tmp_path):
    client = TestClient(make_app(tmp_path, token_node=None))
    assert client.get("/internal/inference/samples").status_code == 404


def test_internal_route_is_not_in_the_v1_openapi(tmp_path):
    paths = TestClient(make_app(tmp_path)).get("/openapi.json").json()["paths"]
    assert not any(p.startswith("/internal") for p in paths)


def _peer_server(samples):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a): ...

        def do_GET(self):
            if self.headers.get("Authorization") != "Bearer nodo-tok":
                self.send_response(401)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            raw = json.dumps({"node_id": "x", "samples": samples}).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=lambda: srv.serve_forever(poll_interval=0.01), daemon=True).start()
    return srv, f"127.0.0.1:{srv.server_address[1]}"


def test_http_peer_samples_collects_and_reports_unreachable_and_unauthorized():
    s1, a1 = _peer_server([["m1", 10.0, True], ["m1", 20.0, False]])
    s2, a2 = _peer_server([["m2", 5.0, True]])
    try:
        peers = [Endpoint("n2", a1), Endpoint("n3", a2), Endpoint("n4", "127.0.0.1:1")]
        got, missing = HttpPeerSamples(peers, "nodo-tok", 0.5).fetch()
        assert sorted((s.model_id, s.latency_ms, s.success) for s in got) == [
            ("m1", 10.0, True), ("m1", 20.0, False), ("m2", 5.0, True)]
        assert missing == ["n4"]
        bad, miss2 = HttpPeerSamples(peers[:1], "mal-token", 0.5).fetch()
        assert bad == [] and miss2 == ["n2"]  # un 401 cuenta como par ausente, no como éxito
    finally:
        s1.shutdown(); s2.shutdown()
