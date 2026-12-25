"""Librería del arnés del Bloque 5 (solo stdlib). Lo puro (percentiles, verificador de «exactamente
una vez», cliente con failover, generador de carga) se prueba en tests/unit/test_experiments_lib.py
sin Docker. Lo que toca Docker está al final y solo se ejerce contra el clúster real.

Instrumento (lecciones de B2-B4): el instante de un kill de PROCESO se toma DENTRO del contenedor; el
de `docker kill` se acota en el host. Un contador que solo ve ceros necesita control positivo
(escenario `control` de api_experiments.py).
"""
from __future__ import annotations

import http.client
import json
import math
import re
import subprocess
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable

NODES = [1, 2, 3, 4, 5]
IDEMPOTENCY_NS = uuid.UUID("5a7f2b0c-3d6e-4f1a-9b8c-0d1e2f3a4b5c")  # = job_service._IDEMPOTENCY_NS


def now_ms() -> int:
    return int(time.time() * 1000)


def CONT(n: int) -> str:
    return f"storm-n{n}-1"


def api_url(n: int) -> str:
    return f"http://localhost:{8000 + n}"


def meta_url(n: int) -> str:
    return f"http://localhost:{9000 + n}"


def expected_job_id(key: str) -> str:
    """El id que la API deriva de una Idempotency-Key: resuelve un resultado desconocido."""
    return str(uuid.uuid5(IDEMPOTENCY_NS, key))


def sh(*cmd: str, timeout: float = 60) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)


def env_token(name: str = "STORM_TOKEN_CLIENT", path: str = ".env") -> str:
    for line in Path(path).read_text().splitlines():
        if line.startswith(name + "="):
            return line.split("=", 1)[1].strip()
    raise SystemExit(f"falta {name} en {path}")


def parse_iso_ms(value: str | None) -> int | None:
    """RFC 3339 con hasta 9 decimales (Go) -> epoch ms."""
    if not value:
        return None
    v = re.sub(r"(\.\d{6})\d+", r"\1", value.replace("Z", "+00:00"))
    return int(datetime.fromisoformat(v).timestamp() * 1000)


# --- estadística --------------------------------------------------------------------------------


def pct(values: list[float], p: float) -> float | None:
    """Rango más cercano (igual que `_summary` de la API)."""
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(0, math.ceil(p * len(ordered)) - 1)]


def summarize(values: list[float]) -> dict[str, Any]:
    if not values:
        return {"n": 0, "p50": None, "p95": None, "max": None}
    return {"n": len(values), "p50": pct(values, 0.5), "p95": pct(values, 0.95), "max": max(values)}


# --- HTTP que nunca lanza ------------------------------------------------------------------------


@dataclass
class Resp:
    status: int  # 0 = sin respuesta (conexión, DNS, timeout)
    body: Any = None
    headers: dict[str, str] = field(default_factory=dict)
    ms: float = 0.0
    err: str = ""

    def error_code(self) -> str:
        return self.body.get("error", "") if isinstance(self.body, dict) else ""

    def detail(self) -> str:
        return str(self.body.get("detail", "")) if isinstance(self.body, dict) else ""


def _parse(raw: bytes) -> Any:
    if not raw:
        return None
    try:
        return json.loads(raw)
    except ValueError:
        return {"raw": raw[:200].decode(errors="replace")}


def request(method: str, url: str, body: Any = None, headers: dict | None = None,
            timeout: float = 30, token: str | None = None) -> Resp:
    data = None if body is None else json.dumps(body).encode()
    h = {"Accept": "application/json", **(headers or {})}
    if data is not None:
        h["Content-Type"] = "application/json"
    if token:
        h["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, data=data, method=method, headers=h)
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            return Resp(r.status, _parse(raw), {k.lower(): v for k, v in r.headers.items()},
                        (time.monotonic() - t0) * 1000)
    except urllib.error.HTTPError as e:  # antes que URLError: es subclase
        raw = e.read()
        return Resp(e.code, _parse(raw), {k.lower(): v for k, v in e.headers.items()},
                    (time.monotonic() - t0) * 1000)
    except (urllib.error.URLError, OSError, http.client.HTTPException) as e:
        return Resp(0, None, {}, (time.monotonic() - t0) * 1000, type(e).__name__)


def send_and_abandon(method: str, url: str, body: Any = None, headers: dict | None = None) -> None:
    """Envía la petición COMPLETA y cierra sin leer la respuesta: el servidor la recibe y la aplica,
    el cliente no ve el resultado (F8: respuesta perdida tras un efecto exitoso)."""
    from urllib.parse import urlsplit

    u = urlsplit(url)
    data = None if body is None else json.dumps(body).encode()
    h = {"Content-Type": "application/json", **(headers or {})}
    conn = http.client.HTTPConnection(u.hostname, u.port, timeout=5)
    try:
        conn.request(method, u.path, body=data, headers=h)  # sendall completo antes de volver
    finally:
        conn.close()


# --- cliente con lista de endpoints (la API v1 tiene una sola URL: el failover es del cliente) ---


@dataclass
class Op:
    kind: str
    t0: int  # epoch ms al empezar
    t1: int  # epoch ms al terminar
    ms: float
    status: int
    node: int
    tries: int
    ok: bool
    attempts: list[tuple[int, int, float]]  # (nodo, estado, ms) de cada intento
    resp: Resp | None = None


# 503 que dicen «este nodo no puede ahora»: otro `api` puede (p. ej. el de la mayoría).
RETRYABLE_503 = {"cluster_unavailable", "submission_failed", "dataset_upload_failed",
                 "model_artifact_unavailable"}


def safe_to_repeat(method: str, path: str, headers: dict | None) -> bool:
    """Repetir en otro nodo no puede duplicar un efecto. `POST /jobs` solo con Idempotency-Key;
    `POST /datasets` porque el nombre es único en `meta` (el reintento puede dar 409)."""
    if method == "GET":
        return True
    if method != "POST":
        return False
    if path == "/jobs":
        return any(k.lower() == "idempotency-key" and v for k, v in (headers or {}).items())
    return (path == "/datasets" or re.fullmatch(r"/models/[^/]+/deploy", path) is not None
            or re.fullmatch(r"/inference/[^/]+", path) is not None)


class Failover:
    """Prueba el siguiente nodo ante error de conexión (estado 0). Por defecto un 5xx declarado no se
    reintenta (política de B5, docs/EXPERIMENTOS_BLOQUE_5.md §0).

    Con `failover_503=True` (Bloque 6, H6-4) también salta ante un 503 de RETRYABLE_503 si la
    petición es segura de repetir. Presupuesto: cada nodo responde 503 como mucho UNA vez por
    llamada; si todos fallan se devuelve el último 503 (no amplifica la sobrecarga, F17)."""

    def __init__(self, nodes: list[int] | None = None, start: int | None = None,
                 per_try: float = 10.0, overall: float = 20.0,
                 req: Callable[..., Resp] = request, sleep: Callable[[float], None] = time.sleep,
                 clock: Callable[[], float] = time.monotonic, pause: float = 0.3,
                 failover_503: bool = False) -> None:
        self._failover_503 = failover_503
        self.nodes = list(nodes or NODES)
        self._cur = self.nodes.index(start) if start in self.nodes else 0
        self._per_try, self._overall, self._pause = per_try, overall, pause
        self._req, self._sleep, self._clock = req, sleep, clock
        self._lock = threading.Lock()

    def call(self, method: str, path: str, body: Any = None, headers: dict | None = None,
             kind: str = "", ok_codes: tuple[int, ...] = (200, 201, 204)) -> Op:
        t0 = now_ms()
        start = self._clock()
        attempts: list[tuple[int, int, float]] = []
        resp = Resp(0, err="sin intentos")
        node = self.nodes[self._cur]
        may_503 = self._failover_503 and safe_to_repeat(method, path, headers)
        refused: dict[int, Resp] = {}  # nodos que ya respondieron 503 en esta llamada
        while True:
            with self._lock:
                first = self._cur
            for i in range(len(self.nodes)):
                idx = (first + i) % len(self.nodes)
                node = self.nodes[idx]
                if node in refused:
                    continue
                if refused and self._clock() - start >= self._overall:
                    break
                resp = self._req(method, api_url(node) + path, body, headers, self._per_try)
                attempts.append((node, resp.status, resp.ms))
                if may_503 and resp.status == 503 and resp.error_code() in RETRYABLE_503:
                    refused[node] = resp
                    continue
                if resp.status != 0:
                    with self._lock:
                        self._cur = idx
                    return Op(kind, t0, now_ms(), (self._clock() - start) * 1000, resp.status,
                              node, len(attempts), resp.status in ok_codes, attempts, resp)
            if refused or self._clock() - start >= self._overall:
                break  # tras un 503 no hay segunda ronda
            self._sleep(self._pause)
        if refused:
            node, resp = list(refused.items())[-1]
        return Op(kind, t0, now_ms(), (self._clock() - start) * 1000, resp.status, node,
                  len(attempts), False, attempts, resp)


# --- carga de fondo --------------------------------------------------------------------------------


class Load:
    """Lecturas a `read_every` s y un POST /jobs con Idempotency-Key cada `post_every` s."""

    def __init__(self, fo: Failover, dataset_id: str, algorithm: str = "linear_regression",
                 target: str | None = "mpg", post_every: float = 5.0, read_every: float = 0.2) -> None:
        self.fo, self.dataset_id, self.algorithm, self.target = fo, dataset_id, algorithm, target
        self.post_every, self.read_every = post_every, read_every
        self.ops: list[Op] = []
        self.attempted: dict[str, str] = {}  # job_id esperado -> clave
        self.accepted: set[str] = set()
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._threads: list[threading.Thread] = []
        self._last_job: str | None = None
        self.started_ms = 0

    def start(self) -> None:
        self.started_ms = now_ms()
        self._threads = [threading.Thread(target=self._reads, daemon=True),
                         threading.Thread(target=self._posts, daemon=True)]
        for t in self._threads:
            t.start()

    def stop(self) -> None:
        self._stop.set()
        for t in self._threads:
            t.join(timeout=60)

    def _record(self, op: Op) -> None:
        with self._lock:
            self.ops.append(op)

    def _reads(self) -> None:
        i = 0
        while not self._stop.is_set():
            paths = ["/jobs", "/models", "/workers"]
            if self._last_job:
                paths.append(f"/jobs/{self._last_job}")
            self._record(self.fo.call("GET", paths[i % len(paths)], kind="read"))
            i += 1
            self._stop.wait(self.read_every)

    def _posts(self) -> None:
        while not self._stop.is_set():
            key = uuid.uuid4().hex
            jid = expected_job_id(key)
            body: dict[str, Any] = {"dataset_id": self.dataset_id, "algorithm": self.algorithm}
            if self.target:
                body["target"] = self.target
            with self._lock:
                self.attempted[jid] = key
            op = self.fo.call("POST", "/jobs", body, {"Idempotency-Key": key}, kind="post")
            if op.ok:
                with self._lock:
                    self.accepted.add(jid)
                    self._last_job = jid
            self._record(op)
            self._stop.wait(self.post_every)


def load_report(ops: list[Op], fault_ms: int | None = None, window_ms: int = 10_000) -> dict[str, Any]:
    failed = [o for o in ops if not o.ok]
    window = [o for o in ops if fault_ms and o.t1 >= fault_ms and o.t0 <= fault_ms + window_ms]
    status0 = [ms for o in ops for (_n, st, ms) in o.attempts if st == 0]
    return {
        "ops": len(ops), "failed": len(failed),
        "failed_detail": [{"kind": o.kind, "status": o.status, "t0": o.t0, "tries": o.tries,
                           "code": o.resp.error_code() if o.resp else ""} for o in failed[:10]],
        "latency_ms": summarize([o.ms for o in ops]),
        "window_max_ms": max((o.ms for o in window), default=None),
        "over_5s": sum(1 for o in ops if o.ms > 5000),
        "status0_attempt_ms": summarize(status0),
        "retried_ops": sum(1 for o in ops if o.tries > 1),
    }


def exactly_once(attempted: set[str], accepted: set[str], present_ids: list[str],
                 known_other: set[str] = frozenset()) -> dict[str, Any]:  # type: ignore[assignment]
    """Perdidos: aceptados que no existen. Duplicados: ids repetidos. Fantasmas: existen sin que se
    haya intentado (ni ser de otra fuente conocida). Un intento FALLIDO que sí existe es un
    resultado desconocido resuelto, no un fantasma."""
    counts = Counter(present_ids)
    return {
        "lost": sorted(i for i in accepted if counts[i] == 0),
        "duplicated": sorted(i for i, c in counts.items() if c > 1),
        "phantom": sorted(i for i in counts if i not in attempted and i not in known_other),
        "unknown_resolved_present": sorted(i for i in attempted - accepted if counts[i] > 0),
        "unknown_resolved_absent": sorted(i for i in attempted - accepted if counts[i] == 0),
    }


def violations(report: dict[str, Any]) -> int:
    return len(report["lost"]) + len(report["duplicated"]) + len(report["phantom"])


FEATURES_RE = re.compile(r"faltan: \[(.*?)\]")


def parse_missing_features(detail: str) -> list[str]:
    """`faltan: ['a', 'b']; sobran: []` (InvalidFeatures) -> ['a', 'b']."""
    m = FEATURES_RE.search(detail or "")
    return re.findall(r"'([^']+)'", m.group(1)) if m else []


# --- Docker y clúster (solo contra el clúster real) -------------------------------------------------


PROCS = ("meta", "store", "worker", "api")


def health_procs(n: int) -> dict[str, bool]:
    """Un solo `docker exec` por nodo: {proceso: ok}. Vacío si el nodo no responde."""
    r = sh("docker", "exec", CONT(n), "storm-nodeinit", "healthcheck", timeout=15)
    return {m.group(1): m.group(2) == "true"
            for m in re.finditer(r"^(\w+) .*ok=(true|false)", r.stdout, re.M)}


def healthy(n: int, proc: str | None = None) -> bool:
    procs = health_procs(n)
    if proc:
        return procs.get(proc, False)
    return bool(procs) and all(procs.values())


def wait_healthy(n: int, proc: str | None = None, timeout: float = 90) -> float | None:
    t0 = time.monotonic()
    while not healthy(n, proc):
        if time.monotonic() - t0 > timeout:
            return None
        time.sleep(1)
    return time.monotonic() - t0


def kill_proc(n: int, proc: str) -> int:
    """kill -9 del proceso; devuelve el epoch ms leído DENTRO del contenedor justo antes."""
    r = sh("docker", "exec", CONT(n), "sh", "-c",
           f"date +%s%3N; kill -9 \"$(cat /run/storm/{proc}.pid)\"", timeout=15)
    if r.returncode or not r.stdout.strip():
        raise RuntimeError(f"kill {n}:{proc} falló: {r.stderr.strip()}")
    return int(r.stdout.strip().splitlines()[0])


def start_proc(n: int, proc: str) -> None:
    sh("docker", "exec", CONT(n), "touch", f"/run/storm/control/start-{proc}", timeout=15)


def kill_node(n: int) -> tuple[int, int]:
    """docker kill; devuelve (antes, después) en epoch ms del host: cota del instante real."""
    a = now_ms()
    sh("docker", "kill", CONT(n), timeout=30)
    return a, now_ms()


def start_node(n: int) -> None:
    sh("docker", "start", CONT(n), timeout=30)


def image_has(n: int, rel: str) -> bool:
    """¿Contiene el contenedor este fichero de src/storm? Detecta una imagen DESACTUALIZADA
    (el código Python va dentro de la imagen: tras tocarlo hay que reconstruirla)."""
    r = sh("docker", "exec", CONT(n), "sh", "-c", f"test -f /app/src/storm/{rel}", timeout=15)
    return r.returncode == 0


def api_env(n: int, var: str) -> str | None:
    """Valor de una variable en el entorno REAL del proceso api (evita etiquetar mal un escenario)."""
    r = sh("docker", "exec", CONT(n), "sh", "-c",
           f"tr '\\0' '\\n' < /proc/$(cat /run/storm/api.pid)/environ | grep '^{var}='", timeout=15)
    return r.stdout.strip().split("=", 1)[1] if r.returncode == 0 and "=" in r.stdout else None


def meta_status(n: int, token: str) -> dict | None:
    r = request("GET", meta_url(n) + "/v1/status", token=token, timeout=2)
    return r.body if r.status == 200 and isinstance(r.body, dict) else None


def leader(token: str) -> int | None:
    for n in NODES:
        st = meta_status(n, token)
        if st and str(st.get("role", "")).lower() == "leader":
            return n
    return None


def meta_get(path: str, token: str) -> Any:
    """Lectura linealizable: solo responde el líder; se prueba cada nodo hasta un 200."""
    for n in NODES:
        r = request("GET", meta_url(n) + path, token=token, timeout=3)
        if r.status == 200:
            return r.body
    return None


def wait_ready(token: str, timeout: float = 120) -> float | None:
    """5 nodos sanos, líder presente y 5 workers ALIVE. Revive solo lo que está caído."""
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        all_ok = True
        for n in NODES:
            procs = health_procs(n)
            for proc in PROCS:
                if not procs.get(proc, False):
                    all_ok = False
                    start_proc(n, proc)
        if all_ok and leader(token) is not None:
            w = request("GET", api_url(1) + "/workers", timeout=5)
            if w.status == 200 and sum(1 for x in w.body if x["status"] == "ALIVE") == 5:
                return time.monotonic() - t0
        time.sleep(1)
    return None


def inventory(via: int, node: int, prefix: str) -> list[dict] | None:
    r = sh("docker", "exec", CONT(via), "storm-blobctl", "ls", f"n{node}", prefix, timeout=15)
    if r.returncode:
        return None
    try:
        return json.loads(r.stdout)["blobs"]
    except (ValueError, KeyError):
        return None
