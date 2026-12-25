#!/usr/bin/env python3
"""Humo de la API pública contra el clúster REAL (Bloque 5). Solo stdlib.

Recorre el contrato v1 de extremo a extremo y compara con lo que dice `meta` directamente
(puerto 900X, token `client` de .env): réplicas del dataset, artefacto del modelo, formatos.
Imprime una línea PASS/FAIL por comprobación y sale con 1 si alguna falla.

Uso: python3 scripts/smoke_api.py [--node 1] [--dataset auto-mpg] [--algorithm linear_regression --target mpg]
Requisitos: clúster en marcha (bash scripts/cluster_fresh.sh) y ./datasets/<dataset>/*.csv|jsonl
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

RESULTS: list[bool] = []


def check(ok: bool, what: str, extra: str = "") -> bool:
    RESULTS.append(bool(ok))
    print(f"{'PASS' if ok else 'FAIL'}  {what}" + (f"  [{extra}]" if extra else ""))
    return bool(ok)


def call(base, method, path, body=None, headers=None, token=None):
    data = None if body is None else json.dumps(body).encode()
    h = {"Accept": "application/json", **(headers or {})}
    if data is not None:
        h["Content-Type"] = "application/json"
    if token:
        h["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(base + path, data=data, method=method, headers=h)
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            raw = r.read()
            return r.status, (json.loads(raw) if raw else None), dict(r.headers)
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, json.loads(raw), dict(e.headers)
        except ValueError:
            return e.code, {"raw": raw[:200].decode(errors="replace")}, dict(e.headers)


def meta_read(path, tok):
    """Lectura de `meta`: solo el LÍDER responde (ReadIndex); un seguidor da 503 not_leader.
    Se prueba cada nodo hasta un 200 (antes se leía siempre el 900N del --node y solo pasaba
    cuando ese nodo era el líder)."""
    last = (0, None, {})
    for n in range(1, 6):
        r = call(f"http://localhost:{9000 + n}", "GET", path, token=tok)
        if r[0] == 200:
            return r
        last = r
    return last


def env_token(name: str) -> str:
    for line in Path(".env").read_text().splitlines():
        if line.startswith(name + "="):
            return line.split("=", 1)[1].strip()
    raise SystemExit(f"falta {name} en .env")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--node", type=int, default=1)
    ap.add_argument("--dataset", default="auto-mpg")
    ap.add_argument("--algorithm", default="linear_regression")
    ap.add_argument("--target", default="mpg")
    ap.add_argument("--timeout", type=int, default=180)
    a = ap.parse_args()
    api = f"http://localhost:{8000 + a.node}"
    tok = env_token("STORM_TOKEN_CLIENT")

    files = sorted(p for p in (Path("datasets") / a.dataset).glob("*") if p.suffix in (".csv", ".jsonl"))
    if not files:
        print(f"no hay csv/jsonl en datasets/{a.dataset}")
        return 2
    rel = f"{a.dataset}/{files[0].name}"
    name = f"smoke-{uuid.uuid4().hex[:8]}"

    # 1. dataset: sube a 3 store y registra en meta
    t0 = time.monotonic()
    st, ds, _ = call(api, "POST", "/datasets", {"name": name, "path": rel})
    check(st == 201 and set(ds or {}) == {"id", "name", "path", "format", "size_bytes", "created_at"},
          "POST /datasets -> 201 con la forma v1", f"{st} {time.monotonic()-t0:.1f}s")
    if st != 201:
        print(json.dumps(ds, indent=1))
        return 1
    st, m_ds, _ = meta_read(f"/v1/datasets/{ds['id']}", tok)
    reps = (m_ds or {}).get("replicas") or []
    check(st == 200 and len(set(reps)) >= 3 and m_ds.get("blob_key") == f"datasets/{ds['id']}/data",
          "meta guarda blob_key y >=3 réplicas distintas", f"replicas={reps}")
    st, dup, _ = call(api, "POST", "/datasets", {"name": name, "path": rel})
    check(st == 409 and dup.get("error") == "dataset_already_exists", "nombre duplicado -> 409")

    # 2. job con Idempotency-Key: el reintento devuelve el mismo job
    key = uuid.uuid4().hex
    body = {"dataset_id": ds["id"], "algorithm": a.algorithm}
    if a.target:
        body["target"] = a.target
    st1, j1, _ = call(api, "POST", "/jobs", body, {"Idempotency-Key": key})
    st2, j2, _ = call(api, "POST", "/jobs", body, {"Idempotency-Key": key})
    check(st1 == 201 and st2 == 201 and j1["id"] == j2["id"], "Idempotency-Key: mismo job al reintentar")
    st3, _j, _ = call(api, "POST", "/jobs", {**body, "params": {"test_size": 0.3}}, {"Idempotency-Key": key})
    check(st3 == 409 and _j.get("error") == "idempotency_key_conflict", "misma clave, otro cuerpo -> 409")
    jid = j1["id"]

    # 3. el job avanza PENDING -> RUNNING -> SUCCEEDED con tiempos y worker reales
    seen, deadline = [], time.monotonic() + a.timeout
    job = j1
    while time.monotonic() < deadline:
        _, job, _ = call(api, "GET", f"/jobs/{jid}")
        if not seen or seen[-1] != job["status"]:
            seen.append(job["status"])
        if job["status"] in ("SUCCEEDED", "FAILED"):
            break
        time.sleep(0.5)
    check(job["status"] == "SUCCEEDED", "el job termina SUCCEEDED",
          f"estados={seen} worker={job.get('worker')} attempt={job.get('attempt')} err={job.get('error_code')}")
    check(job.get("started_at") and job.get("finished_at") and job.get("worker"),
          "started_at, finished_at y worker reales", f"{job.get('started_at')} -> {job.get('finished_at')}")
    if job["status"] != "SUCCEEDED":
        print(json.dumps(job, indent=1))
        return 1

    # 4. modelo: lo creó meta; artefacto con >=3 réplicas y checksum
    _, models, _ = call(api, "GET", "/models")
    mine = [m for m in models if m["job_id"] == jid]
    check(len(mine) == 1 and mine[0]["algorithm"] == a.algorithm, "GET /models: un modelo del job, con algorithm")
    mid = mine[0]["id"]
    _, m_meta, _ = meta_read(f"/v1/models/{mid}", tok)
    art = (m_meta or {}).get("artifact") or {}
    check(len(set(art.get("replicas") or [])) >= 3 and str(art.get("checksum", "")).startswith("sha256:"),
          "meta: artefacto con >=3 réplicas y checksum", f"{art.get('replicas')}")

    # 5. deploy: descarga verificada de una réplica, valida y activa
    st, dep, _ = call(api, "POST", f"/models/{mid}/deploy")
    check(st == 200 and dep.get("is_active") is True, "POST /models/{id}/deploy -> activo", f"{st}")
    st, err, _ = call(api, "POST", f"/inference/{mid}", {"features": {}})
    check(st == 422 and err.get("error") == "invalid_features",
          "inferencia llega al modelo cargado (features vacías -> 422 invalid_features)", f"{st} {err.get('error')}")

    # 6. estadísticas agregadas (cabecera de nodos ausentes solo si alguno falla)
    st, stats, hdr = call(api, "GET", "/inference/stats")
    check(st == 200 and set(stats) == {"global", "by_model"}, "GET /inference/stats -> forma v1",
          f"missing={hdr.get('X-Storm-Stats-Missing') or hdr.get('x-storm-stats-missing')}")

    # 7. otro nodo ve lo mismo (estado único en meta)
    other = f"http://localhost:{8000 + (a.node % 5) + 1}"
    st, seen_other, _ = call(other, "GET", f"/jobs/{jid}")
    check(st == 200 and seen_other["id"] == jid and seen_other["status"] == "SUCCEEDED",
          "otro nodo ve el mismo job SUCCEEDED", other)

    print(f"\n{sum(RESULTS)}/{len(RESULTS)} comprobaciones")
    return 0 if all(RESULTS) else 1


if __name__ == "__main__":
    sys.exit(main())
