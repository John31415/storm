"""Cinco `store` falsos sobre HTTP real, con inyección de fallos (solo para tests).

Semántica de PUT/GET según PROTOCOLO §12.1: 201 creado, 200 mismo contenido, 409 otro
contenido, 422 checksum que no coincide con el cuerpo; GET 200/404. Sin disco: dict en memoria.
"""

from __future__ import annotations

import hashlib
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class FakeStores:
    def __init__(self, ids=("n1", "n2", "n3", "n4", "n5"), token="tok"):
        self.token = token
        self.ids = list(ids)
        self.blobs: dict[str, dict[str, bytes]] = {i: {} for i in ids}
        self.fail_puts: dict[str, int] = {}  # nodo -> próximos N PUT que dan 500
        self.corrupt: set[str] = set()  # nodos que sirven bytes alterados
        self.hang: dict[str, float] = {}
        self.log: list[tuple[str, str, str]] = []  # (nodo, método, clave)
        self._lock = threading.Lock()
        self._srv: dict[str, ThreadingHTTPServer | None] = {}
        for i in ids:
            self._srv[i] = self._start(i)
        self.addrs = {i: f"127.0.0.1:{s.server_address[1]}" for i, s in self._srv.items()}

    def _start(self, node: str) -> ThreadingHTTPServer:
        outer = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _reply(self, status, body=b"", headers=None):
                self.send_response(status)
                for k, v in (headers or {}).items():
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _err(self, status, code):
                self._reply(status, json.dumps({"error": code, "detail": ""}).encode())

            def do_PUT(self):
                n = int(self.headers.get("Content-Length") or 0)
                data = self.rfile.read(n)
                key = self.path.removeprefix("/v1/blobs/")
                if outer.hang.get(node):
                    time.sleep(outer.hang[node])
                with outer._lock:
                    outer.log.append((node, "PUT", key))
                    if self.headers.get("Authorization") != f"Bearer {outer.token}":
                        return self._err(401, "unauthenticated")
                    if outer.fail_puts.get(node, 0) > 0:
                        outer.fail_puts[node] -= 1
                        return self._err(500, "internal")
                    want = self.headers.get("X-Checksum", "")
                    if want != "sha256:" + hashlib.sha256(data).hexdigest():
                        return self._err(422, "checksum_mismatch")
                    have = outer.blobs[node].get(key)
                    if have is None:
                        outer.blobs[node][key] = data
                        return self._reply(201)
                    return self._reply(200) if have == data else self._err(409, "blob_conflict")

            def do_GET(self):
                key = self.path.removeprefix("/v1/blobs/")
                if outer.hang.get(node):
                    time.sleep(outer.hang[node])
                with outer._lock:
                    outer.log.append((node, "GET", key))
                    if self.headers.get("Authorization") != f"Bearer {outer.token}":
                        return self._err(401, "unauthenticated")
                    data = outer.blobs[node].get(key)
                if data is None:
                    return self._err(404, "blob_not_found")
                if node in outer.corrupt:
                    data = data[:-1] + bytes([data[-1] ^ 0xFF])
                self._reply(200, data)

        srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
        srv.daemon_threads = True
        threading.Thread(target=lambda: srv.serve_forever(poll_interval=0.01), daemon=True).start()
        return srv

    @property
    def peers(self) -> dict[str, str]:
        """Direcciones de los 5 (también de los caídos: el puerto sigue en la configuración)."""
        return dict(self.addrs)

    def stop(self, node: str) -> None:
        s = self._srv[node]
        s.shutdown()
        s.server_close()
        self._srv[node] = None

    def close(self) -> None:
        for s in self._srv.values():
            if s:
                s.shutdown()
                s.server_close()

    def holders(self, key: str) -> list[str]:
        return [i for i in self.ids if key in self.blobs[i]]
