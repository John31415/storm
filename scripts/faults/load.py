#!/usr/bin/env python3
"""Generador de carga para F16 (Overload): envía POST /jobs a un ritmo fijo y mide.

Solo biblioteca estándar. Los envíos se programan en el tiempo (ritmo abierto): cada
hilo lanza su siguiente petición a la hora que le toca aunque la anterior fuera lenta,
y se mide el RETRASO de programación. Si ese retraso crece, quien se satura es ESTE
cliente (más --workers), no el servidor; el resumen lo avisa.

Alcance honesto del Bloque 1: con el backend simulado (STORM_API_BACKEND=fake) esto
mide el rendimiento de la API y del FakeCluster; los jobs no llegan a ejecutarse.
El límite de capacidad real (workers, cola, backpressure) se mide desde el Bloque 3.
"""
from __future__ import annotations

import argparse
import json
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path


def call(method: str, url: str, body: dict | None, timeout: float) -> tuple[int | None, str, bytes]:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, "", resp.read()
    except urllib.error.HTTPError as err:
        return err.code, "", err.read()
    except TimeoutError:
        return None, "timeout", b""
    except urllib.error.URLError as err:
        reason = err.reason
        kind = "timeout" if isinstance(reason, TimeoutError) or "timed out" in str(reason) else "connection"
        return None, kind, b""
    except OSError:
        return None, "connection", b""


def percentile(sorted_values: list[float], p: float) -> float:
    if not sorted_values:
        return float("nan")
    index = min(len(sorted_values) - 1, max(0, round(p / 100 * (len(sorted_values) - 1))))
    return sorted_values[index]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--base", required=True, help="URL base de la API, p. ej. http://127.0.0.1:8001")
    ap.add_argument("--rate", type=float, default=50, help="peticiones por segundo en total")
    ap.add_argument("--seconds", type=float, default=20)
    ap.add_argument("--workers", type=int, default=8, help="hilos del cliente")
    ap.add_argument("--timeout", type=float, default=5, help="timeout de cada petición (s)")
    ap.add_argument("--dataset-path", default="auto-mpg/auto-mpg.csv")
    ap.add_argument("--target", default="mpg")
    ap.add_argument("--algorithm", default="linear_regression")
    ap.add_argument("--out", help="directorio donde guardar results.jsonl y summary.json")
    args = ap.parse_args()
    if args.rate <= 0 or args.seconds <= 0 or args.workers <= 0:
        ap.error("--rate, --seconds y --workers deben ser > 0")

    name = f"f16-{int(time.time())}"
    status, kind, body = call("POST", f"{args.base}/datasets", {"name": name, "path": args.dataset_path}, args.timeout)
    if status != 201:
        print(f"ERROR: no se pudo registrar el dataset ({status} {kind} {body[:200]!r})", file=sys.stderr)
        return 2
    dataset_id = json.loads(body)["id"]
    payload = {"dataset_id": dataset_id, "algorithm": args.algorithm, "target": args.target}

    interval = args.workers / args.rate  # cada hilo envía una petición cada `interval` s
    t_start = time.monotonic() + 0.2
    t_end = t_start + args.seconds
    events: list[dict] = []
    lock = threading.Lock()

    def worker(index: int) -> None:
        k = 0
        while True:
            due = t_start + index * (interval / args.workers) + k * interval
            if due >= t_end:
                return
            wait = due - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            sent = time.monotonic()
            status, kind, _ = call("POST", f"{args.base}/jobs", payload, args.timeout)
            done = time.monotonic()
            with lock:
                events.append({
                    "t": round(sent - t_start, 4), "lag_ms": round((sent - due) * 1000, 2),
                    "latency_ms": round((done - sent) * 1000, 2), "status": status, "error": kind,
                })
            k += 1

    threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(args.workers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    lat = sorted(e["latency_ms"] for e in events)
    by_status: dict[str, int] = {}
    for e in events:
        key = str(e["status"]) if e["status"] is not None else f"error:{e['error']}"
        by_status[key] = by_status.get(key, 0) + 1
    ok = by_status.get("201", 0)
    lag_max = max((e["lag_ms"] for e in events), default=0)
    span = max(max((e["t"] for e in events), default=0), 1e-9) if len(events) > 1 else args.seconds
    summary = {
        "base": args.base, "target_rate": args.rate, "seconds": args.seconds, "workers": args.workers,
        "sent": len(events),
        # sobre el tiempo REAL de envío: si el cliente va tarde, no aparenta el ritmo pedido
        "achieved_rate": round(len(events) / span, 2),
        "accepted_201": ok, "by_status": dict(sorted(by_status.items())),
        "latency_ms": {"p50": percentile(lat, 50), "p95": percentile(lat, 95), "p99": percentile(lat, 99),
                       "max": lat[-1] if lat else float("nan")},
        "client_schedule_lag_ms_max": lag_max,
        "client_saturated": lag_max > 1000 * interval,
    }
    print(json.dumps(summary, indent=2))
    if summary["client_saturated"]:
        print("AVISO: el cliente se retrasó más de un intervalo; los números miden también la saturación "
              "de ESTE generador. Sube --workers.", file=sys.stderr)
    if args.out:
        out = Path(args.out)
        out.mkdir(parents=True, exist_ok=True)
        (out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        (out / "results.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
        print(f"evidencia guardada en {out}/", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
