"""Canal api<->api de solo lectura para las estadísticas agregadas (PROTOCOLO §13)."""

from __future__ import annotations

import http.client
import json
from concurrent.futures import ThreadPoolExecutor

from storm.application.services.inference_stats_service import PeerSampleSource, Sample
from storm.infrastructure.cluster.meta_client import Endpoint

SAMPLES_PATH = "/internal/inference/samples"


class HttpPeerSamples(PeerSampleSource):
    def __init__(self, peers: list[Endpoint], token: str, timeout_s: float = 1.0) -> None:
        self._peers = peers
        self._token = token
        self._timeout = timeout_s

    def fetch(self) -> tuple[list[Sample], list[str]]:
        if not self._peers:
            return [], []
        samples: list[Sample] = []
        missing: list[str] = []
        with ThreadPoolExecutor(max_workers=len(self._peers)) as pool:
            futures = [(p, pool.submit(self._one, p)) for p in self._peers]
            for peer, fut in futures:
                try:
                    samples.extend(fut.result())
                except Exception:  # noqa: BLE001 - un par caído no rompe la consulta
                    missing.append(peer.node_id)
        return samples, missing

    def _one(self, peer: Endpoint) -> list[Sample]:
        conn = http.client.HTTPConnection(peer.addr, timeout=self._timeout)
        try:
            conn.request("GET", SAMPLES_PATH, headers={"Authorization": f"Bearer {self._token}"})
            resp = conn.getresponse()
            raw = resp.read()
        finally:
            conn.close()
        if resp.status != 200:
            raise RuntimeError(f"{peer.node_id}: http {resp.status}")
        return [Sample(m, float(lat), bool(ok)) for m, lat, ok in json.loads(raw)["samples"]]
