"""Cliente de réplicas de `store` en Python (docs/API_REMOTA.md §5).

Reimplementa `internal/blobclient/client.go` (PROTOCOLO §12.4); si divergen, es un defecto:
el orden de candidatos se contrasta con `testdata/order_vectors.json` en ambos lenguajes.

  - Orden: nodo propio primero; el resto por sha256(key ‖ 0x00 ‖ node_id) ascendente
    (comparación de bytes), desempate por node_id.
  - put: RF copias EXACTAS; lanza en paralelo solo las que faltan; un fallo pasa al siguiente
    candidato; agotados, pausa y reintento de los fallidos hasta `deadline_s`; 409 es definitivo;
    el resultado lista solo las réplicas que confirmaron (201/200).
  - get: réplicas registradas primero, luego el resto, siempre en el orden de `order`; el
    SHA-256 se verifica mientras se descarga y el fichero solo se publica (rename) si coincide
    con el checksum REGISTRADO en `meta`. Caché por contenido: nunca está obsoleta.

Solo stdlib. Límite declarado: el plazo de una transferencia es por operación de socket
(`transfer_s`), no un plazo total como el `context` de Go; lo acota además el plazo global.
"""

from __future__ import annotations

import hashlib
import http.client
import os
import re
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Callable

from storm.domain.model import ArtifactRef

_SEGMENT = re.compile(r"^[a-z0-9._-]+$")
_CHUNK = 1 << 20


class ReplicaError(Exception):
    """Fallo de una operación contra un `store`."""


class InvalidBlobKey(ValueError):
    """Clave que `store` rechazaría (PROTOCOLO §12.1)."""


class BlobConflict(ReplicaError):
    """La clave existe en algún `store` con otro contenido. Definitivo, no se reintenta."""


class ReplicasInsufficient(ReplicaError):
    """No se alcanzaron RF confirmaciones antes del plazo."""

    def __init__(self, key: str, confirmed: list[str], needed: int, last: Exception | None):
        super().__init__(
            f"{key}: {len(confirmed)} de {needed} réplicas confirmadas {confirmed}; último error: {last}"
        )
        self.confirmed = confirmed
        self.needed = needed
        self.last = last


class BlobUnavailable(ReplicaError):
    """Ninguna réplica sirvió el blob con el checksum esperado."""

    def __init__(self, key: str, last: Exception | None):
        super().__init__(f"{key}: ninguna réplica lo sirvió verificado; último error: {last}")
        self.last = last


def valid_key(key: str) -> bool:
    segments = key.split("/")
    return all(
        _SEGMENT.match(s)
        and s not in (".", "..")
        and not s.startswith((".tmp-", ".corrupt-"))
        for s in segments
    )


def file_sum(path: Path | str) -> tuple[str, int]:
    h = hashlib.sha256()
    size = 0
    with open(path, "rb") as f:
        while chunk := f.read(_CHUNK):
            h.update(chunk)
            size += len(chunk)
    return "sha256:" + h.hexdigest(), size


def parse_store_peers(spec: str) -> dict[str, str]:
    """`"n1=n1:7002,n2=n2:7002"` -> {"n1": "n1:7002", ...}."""
    out: dict[str, str] = {}
    for raw in (p.strip() for p in spec.split(",")):
        if raw:
            node_id, _, addr = raw.partition("=")
            if not addr:
                raise ValueError(f"par de store inválido: {raw!r} (se espera id=host:puerto)")
            out[node_id.strip()] = addr.strip()
    return out


class ReplicaClient:
    def __init__(
        self,
        self_id: str,
        peers: dict[str, str],
        token: str | None,
        *,
        rf: int = 3,
        transfer_s: float = 60.0,
        deadline_s: float = 30.0,
        retry_s: float = 0.5,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if rf < 1 or rf > len(peers):
            raise ValueError(f"RF={rf} no cabe en {len(peers)} store")
        if min(transfer_s, deadline_s, retry_s) <= 0:
            raise ValueError("transfer_s, deadline_s y retry_s deben ser > 0")
        self.self_id = self_id
        self.peers = dict(peers)
        self._token = token
        self.rf = rf
        self._transfer = transfer_s
        self._deadline = deadline_s
        self._retry = retry_s
        self._now = monotonic
        self._sleep = sleep

    # --- orden de candidatos (idéntico a Go) -------------------------------

    def order(self, key: str) -> list[str]:
        rest = sorted(
            (i for i in self.peers if i != self.self_id),
            key=lambda i: (hashlib.sha256(f"{key}\x00{i}".encode()).digest(), i),
        )
        head = [self.self_id] if self.self_id in self.peers else []
        return head + rest

    # --- escritura -----------------------------------------------------------

    def put(self, key: str, path: Path | str) -> ArtifactRef:
        if not valid_key(key):
            raise InvalidBlobKey(key)
        checksum, size = file_sum(path)
        deadline = self._now() + self._deadline
        order = self.order(key)
        confirmed: set[str] = set()
        last: Exception | None = None

        def insufficient() -> ReplicasInsufficient:
            return ReplicasInsufficient(
                key, [i for i in order if i in confirmed], self.rf, last
            )

        while True:
            todo = [i for i in order if i not in confirmed]
            while todo and len(confirmed) < self.rf and self._now() < deadline:
                need = self.rf - len(confirmed)
                batch, todo = todo[:need], todo[need:]
                conflict: BlobConflict | None = None
                with ThreadPoolExecutor(max_workers=len(batch)) as pool:
                    futures = {
                        pool.submit(self._put_one, i, key, path, checksum, size, deadline): i
                        for i in batch
                    }
                    for fut, node in futures.items():
                        try:
                            fut.result()
                            confirmed.add(node)
                        except BlobConflict as error:
                            conflict = error
                        except Exception as error:  # noqa: BLE001 - se informa y se reintenta
                            last = error
                if conflict is not None:
                    raise conflict
            if len(confirmed) >= self.rf:
                break
            remaining = deadline - self._now()
            if remaining <= 0:
                raise insufficient()
            self._sleep(min(self._retry, remaining))
        return ArtifactRef(
            key=key,
            checksum=checksum,
            size=size,
            replicas=tuple(i for i in order if i in confirmed),
        )

    def _put_one(
        self, node: str, key: str, path: Path | str, checksum: str, size: int, deadline: float
    ) -> None:
        timeout = min(self._transfer, deadline - self._now())
        if timeout <= 0:
            raise ReplicaError(f"{node}: plazo agotado")
        headers = {"X-Checksum": checksum, "Content-Length": str(size)}
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        conn = http.client.HTTPConnection(self.peers[node], timeout=timeout, blocksize=_CHUNK)
        try:
            with open(path, "rb") as body:
                try:
                    conn.request("PUT", f"/v1/blobs/{key}", body=body, headers=headers)
                    resp = conn.getresponse()
                    text = resp.read(512).decode(errors="replace").strip()
                except (OSError, http.client.HTTPException) as error:
                    raise ReplicaError(f"{node}: {type(error).__name__}: {error}") from error
        finally:
            conn.close()
        if resp.status in (200, 201):
            return
        if resp.status == 409:
            raise BlobConflict(f"{node}: {text}")
        raise ReplicaError(f"{node}: http {resp.status} {text}")

    # --- lectura -------------------------------------------------------------

    def get(self, key: str, checksum: str, hint: list[str] | tuple[str, ...], dst: Path) -> None:
        """Deja en `dst` el blob con `checksum`. Si ya está y coincide, no usa la red."""
        if not valid_key(key):
            raise InvalidBlobKey(key)
        try:
            if file_sum(dst)[0] == checksum:
                return
        except OSError:
            pass
        order = self.order(key)
        hinted = set(hint)
        candidates = [i for i in order if i in hinted] + [i for i in order if i not in hinted]
        last: Exception | None = None
        for node in candidates:
            try:
                self._get_one(node, key, checksum, Path(dst))
                return
            except Exception as error:  # noqa: BLE001 - se prueba la siguiente réplica
                last = error
        raise BlobUnavailable(key, last)

    def _get_one(self, node: str, key: str, checksum: str, dst: Path) -> None:
        headers = {"Authorization": f"Bearer {self._token}"} if self._token else {}
        conn = http.client.HTTPConnection(self.peers[node], timeout=self._transfer)
        started = self._now()
        tmp_name: str | None = None
        try:
            try:
                conn.request("GET", f"/v1/blobs/{key}", headers=headers)
                resp = conn.getresponse()
            except (OSError, http.client.HTTPException) as error:
                raise ReplicaError(f"{node}: {type(error).__name__}: {error}") from error
            if resp.status != 200:
                text = resp.read(256).decode(errors="replace").strip()
                raise ReplicaError(f"{node}: http {resp.status} {text}")
            dst.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp_name = tempfile.mkstemp(dir=dst.parent, prefix=".part-")
            h = hashlib.sha256()
            try:
                with os.fdopen(fd, "wb") as out:
                    while chunk := resp.read(_CHUNK):
                        if self._now() - started > self._transfer:
                            raise ReplicaError(f"{node}: transferencia demasiado larga")
                        h.update(chunk)
                        out.write(chunk)
                    got = "sha256:" + h.hexdigest()
                    if got != checksum:
                        raise ReplicaError(
                            f"{node}: checksum_mismatch: sirvió {got}, se esperaba {checksum}"
                        )
                    out.flush()
                    os.fsync(out.fileno())
            except (OSError, http.client.HTTPException) as error:
                raise ReplicaError(f"{node}: {type(error).__name__}: {error}") from error
            os.replace(tmp_name, dst)
            tmp_name = None
        finally:
            conn.close()
            if tmp_name is not None:
                try:
                    os.unlink(tmp_name)
                except OSError:
                    pass
