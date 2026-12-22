"""Clúster `meta` falso sobre HTTP real, con inyección de fallos (solo para tests).

Reproduce lo observable de `meta` que el cliente Python usa (PROTOCOLO §4, §11.2, §12.2):
un líder y réplicas que responden `503 not_leader`; `POST` idempotente por `id`;
`queue_full`; `no_quorum` ANTES o DESPUÉS de aplicar el comando; nodos caídos o colgados.
No simula Raft: lo que se prueba es la conducta del CLIENTE ante esas respuestas.
"""

from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

TS = "2026-12-20T10:00:00.123456789Z"  # 9 decimales, como time.Time de Go


class FakeMeta:
    def __init__(self, n: int = 3, token: str | None = "tok", queue_max: int | None = None):
        self.token = token
        self.leader: int | None = 0
        self.queue_max = queue_max
        self.lock = threading.RLock()
        self.datasets: dict[str, dict] = {}
        self.jobs: dict[str, dict] = {}
        self.models: dict[str, dict] = {}
        self.workers: list[dict] = [{"hostname": "n1", "status": "ALIVE", "cpus_total": 2.0}]
        self.calls: list[tuple[int, str, str]] = []  # (nodo, método, ruta)
        self.no_quorum_after_apply = 0  # próximas N escrituras: aplicar y luego 503
        self.no_quorum_before_apply = 0  # próximas N escrituras: 503 sin aplicar
        self.hang: dict[int, float] = {}  # nodo -> segundos de retraso
        self._servers: list[ThreadingHTTPServer | None] = []
        for idx in range(n):
            self._servers.append(self._start(idx))

    # --- ciclo de vida ----------------------------------------------------

    def _start(self, idx: int) -> ThreadingHTTPServer:
        outer = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):  # silencio
                pass

            def _go(self, method: str):
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length)) if length else None
                status, data = outer._handle(idx, method, self.path, body, self.headers)
                raw = b"" if data is None else json.dumps(data).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self):
                self._go("GET")

            def do_POST(self):
                self._go("POST")

        srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
        srv.daemon_threads = True
        threading.Thread(target=lambda: srv.serve_forever(poll_interval=0.01), daemon=True).start()
        return srv

    @property
    def addrs(self) -> list[str]:
        return [f"127.0.0.1:{s.server_address[1]}" for s in self._servers if s is not None]

    def peers(self, self_idx: int = 0) -> str:
        return ",".join(f"n{i}=127.0.0.1:{s.server_address[1]}" for i, s in enumerate(self._servers) if s)

    def stop(self, idx: int) -> None:
        """Nodo caído: el puerto deja de aceptar (ConnectionRefused)."""
        srv = self._servers[idx]
        srv.shutdown()
        srv.server_close()
        self._servers[idx] = None  # type: ignore[assignment]

    def close(self) -> None:
        for s in self._servers:
            if s is not None:
                s.shutdown()
                s.server_close()

    def count(self, method: str, prefix: str) -> int:
        return sum(1 for _, m, p in self.calls if m == method and p.startswith(prefix))

    # --- fixtures -----------------------------------------------------------

    def add_model(self, name: str, version: int, job_id: str, active: bool = False,
                  replicas: tuple[str, ...] = ("n1", "n2", "n3"), artifact: dict | None = None) -> str:
        mid = f"m-{name}-{version}"
        self.models[mid] = {
            "id": mid, "name": name, "version": version, "job_id": job_id,
            "algorithm": "mlp", "artifact_path": f"models/{job_id}/1/model.joblib",
            "metrics": {"accuracy": 0.9}, "created_at": TS, "is_active": active,
            "artifact": {"key": f"models/{job_id}/1/model.joblib",
                         "checksum": "sha256:" + "ab" * 32, "size": 10,
                         "replicas": list(replicas)},
        }
        if artifact is not None:
            self.models[mid]["artifact"] = artifact
            self.models[mid]["artifact_path"] = artifact["key"]
        return mid

    # --- semántica ----------------------------------------------------------

    def _handle(self, idx: int, method: str, path: str, body: Any, headers) -> tuple[int, Any]:
        if self.hang.get(idx):
            time.sleep(self.hang[idx])
        with self.lock:
            self.calls.append((idx, method, path))
            if self.token and headers.get("Authorization") != f"Bearer {self.token}":
                return 401, {"error": "unauthenticated", "detail": "token"}
            if self.leader != idx:
                return 503, {"error": "not_leader", "detail": "no soy líder", "leader": None}
            write = method == "POST"
            if write and self.no_quorum_before_apply > 0:
                self.no_quorum_before_apply -= 1
                return 503, {"error": "no_quorum", "detail": "sin mayoría"}
            status, data = self._apply(method, path, body)
            if write and self.no_quorum_after_apply > 0 and status < 300:
                self.no_quorum_after_apply -= 1
                return 503, {"error": "no_quorum", "detail": "sin mayoría (ya aplicado)"}
            return status, data

    def _apply(self, method: str, path: str, body: Any) -> tuple[int, Any]:
        route, _, query = path.partition("?")
        parts = [p for p in route.split("/") if p]  # v1, kind, id?, verb?
        kind = parts[1] if len(parts) > 1 else ""
        ident = parts[2] if len(parts) > 2 else None
        if kind == "datasets":
            return self._datasets(method, ident, body)
        if kind == "jobs":
            return self._jobs(method, ident, body)
        if kind == "models":
            return self._models(method, ident, parts[3] if len(parts) > 3 else None, query)
        if kind == "workers":
            return 200, self.workers
        return 404, {"error": "not_found", "detail": route}

    def _datasets(self, method, ident, body):
        if method == "GET":
            if ident is None:
                return 200, list(self.datasets.values())
            d = self.datasets.get(ident)
            return (200, d) if d else (404, {"error": "dataset_not_found", "detail": ident})
        existing = self.datasets.get(body["id"])
        if existing:
            same = all(existing.get(k) == v for k, v in body.items() if k != "replicas")
            return (200, existing) if same else (409, {"error": "dataset_already_exists", "detail": ""})
        if any(d["name"] == body["name"] for d in self.datasets.values()):
            return 409, {"error": "dataset_already_exists", "detail": body["name"]}
        if body.get("blob_key") and len(set(body.get("replicas") or [])) < 3:
            return 422, {"error": "insufficient_replicas", "detail": "menos de 3"}
        d = {**body, "created_at": TS}
        self.datasets[body["id"]] = d
        return 201, d

    def _jobs(self, method, ident, body):
        if method == "GET":
            if ident is None:
                return 200, list(self.jobs.values())
            j = self.jobs.get(ident)
            return (200, j) if j else (404, {"error": "job_not_found", "detail": ident})
        existing = self.jobs.get(body["id"])
        if existing:
            same = all(existing.get(k) == body[k] for k in ("dataset_id", "algorithm", "params"))
            return (200, existing) if same else (409, {"error": "job_id_conflict", "detail": ""})
        if body["dataset_id"] not in self.datasets:
            return 404, {"error": "dataset_not_found", "detail": body["dataset_id"]}
        if self.queue_max is not None and len(self.jobs) >= self.queue_max:
            return 503, {"error": "queue_full", "detail": f"tope {self.queue_max}"}
        j = {**body, "status": "PENDING", "created_at": TS, "started_at": None,
             "finished_at": None, "error": None, "metrics": None, "model_id": None,
             "attempt": 0, "worker": None, "error_code": None}
        self.jobs[body["id"]] = j
        return 201, j

    def _models(self, method, ident, verb, query):
        if method == "GET":
            if ident is None:
                name = dict(q.split("=", 1) for q in query.split("&") if q).get("name")
                items = [m for m in self.models.values() if name is None or m["name"] == name]
                return 200, items
            m = self.models.get(ident)
            return (200, m) if m else (404, {"error": "model_not_found", "detail": ident})
        m = self.models.get(ident)
        if not m:
            return 404, {"error": "model_not_found", "detail": ident}
        for other in self.models.values():
            if other["name"] == m["name"]:
                other["is_active"] = False
        m["is_active"] = True
        return 200, m
