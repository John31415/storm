"""Cliente HTTP de `meta` con lista de endpoints (docs/API_REMOTA.md §2).

Espejo de `HTTPMeta` (internal/worker/httpmeta.go) con UNA diferencia deliberada: el agente
Go devuelve `no_quorum` a quien lo llama porque ya repite en su propio bucle; el `api`
atiende una petición HTTP síncrona, así que reintenta DENTRO de la petición, con el mismo
`id`, hasta un plazo. Agotado el plazo lanza MetaUnavailable e indica si el resultado de
una escritura es DESCONOCIDO.

Solo stdlib (`http.client`): `httpx` es dependencia de desarrollo y no está en la imagen.
Este cliente NO oculta nada: la elección del líder, el reintento y el plazo están aquí.

Seguridad del reintento: solo se reintentan lecturas y escrituras con clave natural
(`id` de job o dataset, `activate` como `set` del puntero). Quien añada una escritura no
idempotente a este cliente debe pasar `retry_unknown=False`.
"""

from __future__ import annotations

import http.client
import json
import logging
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Any, Callable
from urllib.parse import quote

from storm.application.interfaces.cluster import ClusterUnavailable

_log = logging.getLogger("storm.meta_client")

# 503 con estos códigos: la réplica no es líder / no atiende; la operación NO se aplicó.
_NOT_AUTHORITATIVE = {"not_leader", "node_unavailable"}


class MetaError(Exception):
    """Respuesta autoritativa de `meta` que no es éxito (4xx, o 503 `queue_full`)."""

    def __init__(self, status: int, code: str, detail: str = "") -> None:
        super().__init__(f"{status} {code}: {detail}")
        self.status = status
        self.code = code
        self.detail = detail


class MetaUnavailable(ClusterUnavailable):
    """Ningún `meta` dio una respuesta con autoridad antes del plazo.

    `outcome_unknown` es True si fue una ESCRITURA y algún intento pudo haberse aplicado
    (timeout, corte tras enviar, `no_quorum`). Es False si seguro no se aplicó.
    """

    def __init__(self, detail: str, outcome_unknown: bool = False) -> None:
        super().__init__(detail)
        self.outcome_unknown = outcome_unknown


@dataclass(frozen=True)
class Endpoint:
    node_id: str
    addr: str  # host:puerto


def parse_peers(spec: str, self_id: str = "") -> list[Endpoint]:
    """`"n1=n1:7001,n2=n2:7001"` (formato de `peers_for`) o `"host:7001,..."`.

    Orden: el nodo propio primero, el resto por `node_id` (igual que HTTPMeta).
    """
    items: list[Endpoint] = []
    for raw in (p.strip() for p in spec.split(",")):
        if not raw:
            continue
        if "=" in raw:
            node_id, addr = raw.split("=", 1)
        else:
            node_id, addr = raw, raw
        items.append(Endpoint(node_id.strip(), addr.strip()))
    items.sort(key=lambda e: (e.node_id != self_id, e.node_id))
    return items


class MetaClient:
    def __init__(
        self,
        endpoints: list[Endpoint],
        token: str | None,
        *,
        attempt_timeout_s: float = 1.0,
        deadline_s: float = 5.0,
        pause_s: float = 0.2,
        max_waiters: int = 16,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if not endpoints:
            raise ValueError("sin endpoints de meta")
        self._endpoints = list(endpoints)
        self._token = token
        self._attempt_timeout = attempt_timeout_s
        self._deadline = deadline_s
        self._pause = pause_s
        self._now = monotonic
        self._sleep = sleep
        self._lock = threading.Lock()
        # Límite de peticiones que siguen reintentando sin autoridad (H6-9). Las rutas de la
        # API son síncronas: sin tope, `meta` sin quórum agota el pool de hilos y frena
        # también la inferencia cacheada.
        self._waiters = threading.BoundedSemaphore(max_waiters)
        self._last = 0  # índice del último endpoint que respondió con autoridad

    # --- API pública del cliente ------------------------------------------

    def get(self, path: str, *, request_id: str | None = None) -> tuple[int, Any]:
        return self._do("GET", path, None, write=False, request_id=request_id)

    def post(
        self,
        path: str,
        body: dict[str, Any] | None = None,
        *,
        request_id: str | None = None,
    ) -> tuple[int, Any]:
        """Escritura idempotente por clave natural: se reintenta tras resultado desconocido."""
        return self._do("POST", path, body or {}, write=True, request_id=request_id)

    @staticmethod
    def q(value: str) -> str:
        """Escapa un segmento de ruta o de query."""
        return quote(value, safe="")

    # --- núcleo -------------------------------------------------------------

    def _do(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None,
        *,
        write: bool,
        request_id: str | None,
    ) -> tuple[int, Any]:
        rid = request_id or uuid.uuid4().hex
        payload = None if body is None else json.dumps(body).encode()
        start_at = self._now()
        deadline = start_at + self._deadline
        n = len(self._endpoints)
        ambiguous = False  # alguna escritura pudo aplicarse sin que lo supiéramos
        last_detail = "sin respuesta"
        attempts = 0
        waiting = False  # esta petición ocupa uno de los huecos de espera
        try:
            while True:
                with self._lock:
                    first = self._last
                for i in range(n):
                    remaining = deadline - self._now()
                    if remaining <= 0:
                        return self._give_up(path, rid, attempts, write, ambiguous, last_detail)
                    idx = (first + i) % n
                    ep = self._endpoints[idx]
                    # Un intento colgado también retiene el hilo: para seguir hace falta hueco.
                    if not waiting and attempts and (
                        self._now() - start_at >= self._attempt_timeout
                    ):
                        waiting = self._waiters.acquire(blocking=False)
                        if not waiting:
                            return self._give_up(path, rid, attempts, write, ambiguous,
                                                 f"{last_detail} (sin hueco de espera)")
                    attempts += 1
                    try:
                        status, data = self._send(
                            ep, method, path, payload, rid, min(self._attempt_timeout, remaining)
                        )
                    except ConnectionRefusedError as error:
                        last_detail = f"{ep.node_id}: {error}"  # no llegó a enviarse
                        continue
                    except (OSError, http.client.HTTPException) as error:
                        ambiguous = ambiguous or write  # timeout o corte: pudo aplicarse
                        last_detail = f"{ep.node_id}: {type(error).__name__}: {error}"
                        continue
                    code = data.get("error", "") if isinstance(data, dict) else ""
                    text = str(data.get("detail", "")) if isinstance(data, dict) else ""
                    if 200 <= status < 300:
                        self._remember(idx)
                        self._trace("ok", method, path, rid, ep, attempts, status)
                        return status, data
                    if status == 503 and code in _NOT_AUTHORITATIVE:
                        last_detail = f"{ep.node_id}: {code}"
                        continue
                    if status == 503 and code == "queue_full":
                        self._remember(idx)
                        raise MetaError(status, code, text)
                    if status == 503 and code == "no_quorum":
                        self._remember(idx)  # hay líder: empezar la ronda siguiente por él
                        ambiguous = ambiguous or write
                        last_detail = f"{ep.node_id}: no_quorum"
                        continue
                    if 400 <= status < 500:
                        self._remember(idx)
                        raise MetaError(status, code, text)
                    ambiguous = ambiguous or write  # otros 5xx
                    last_detail = f"{ep.node_id}: http {status} {code}"
                remaining = deadline - self._now()
                if remaining <= 0:
                    return self._give_up(path, rid, attempts, write, ambiguous, last_detail)
                if not waiting:  # ronda entera fallida: dormir y reintentar exige un hueco
                    waiting = self._waiters.acquire(blocking=False)
                    if not waiting:
                        return self._give_up(path, rid, attempts, write, ambiguous,
                                             f"{last_detail} (sin hueco de espera)")
                self._sleep(min(self._pause, remaining))
        finally:
            if waiting:
                self._waiters.release()

    def _give_up(
        self, path: str, rid: str, attempts: int, write: bool, ambiguous: bool, detail: str
    ) -> tuple[int, Any]:
        unknown = write and ambiguous
        _log.warning(
            json.dumps(
                {
                    "event": "meta_unavailable",
                    "request_id": rid,
                    "path": path,
                    "attempts": attempts,
                    "outcome_unknown": unknown,
                    "last": detail,
                }
            )
        )
        suffix = (
            " (resultado desconocido: la operación PUEDE haberse aplicado)" if unknown else ""
        )
        raise MetaUnavailable(f"meta no disponible: {detail}{suffix}", unknown)

    def _remember(self, idx: int) -> None:
        with self._lock:
            self._last = idx

    def _trace(
        self, event: str, method: str, path: str, rid: str, ep: Endpoint, attempts: int, status: int
    ) -> None:
        if _log.isEnabledFor(logging.DEBUG):
            _log.debug(
                json.dumps(
                    {
                        "event": f"meta_{event}",
                        "request_id": rid,
                        "peer": ep.node_id,
                        "method": method,
                        "path": path,
                        "attempts": attempts,
                        "status": status,
                    }
                )
            )

    def _send(
        self,
        ep: Endpoint,
        method: str,
        path: str,
        payload: bytes | None,
        rid: str,
        timeout: float,
    ) -> tuple[int, Any]:
        headers = {"X-Request-Id": rid, "Accept": "application/json"}
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        if payload is not None:
            headers["Content-Type"] = "application/json"
        conn = http.client.HTTPConnection(ep.addr, timeout=timeout)
        try:
            conn.request(method, path, body=payload, headers=headers)
            resp = conn.getresponse()
            raw = resp.read()
        finally:
            conn.close()
        if not raw:
            return resp.status, None
        try:
            return resp.status, json.loads(raw)
        except ValueError:
            return resp.status, {"error": "bad_body", "detail": raw[:200].decode(errors="replace")}
