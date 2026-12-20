#!/usr/bin/env python3
"""Humo de extremo a extremo del Bloque 3 (solo stdlib). Uso: python3 scripts/smoke_worker.py [algoritmo]

Registra un dataset en `meta`, envía un job y espera a SUCCEEDED, hablando con los `meta` por
los puertos publicados (9001..9005 -> 7001). Los tokens se leen del propio contenedor.
Salida corta: no pega JSON enormes.
"""
import json, os, subprocess, sys, time, urllib.request, urllib.error, uuid

NODES = [1, 2, 3, 4, 5]
CONT = lambda n: f"storm-n{n}-1"          # nombre que crea cluster_up.sh
PORT = lambda n: 9000 + n
DATASETS = {"linear_regression": ("auto-mpg/auto-mpg.csv", {"target": "mpg"}),
            "tfidf_logreg": ("ag-news/ag-news-train.jsonl", {"target": "label"}),
            "mlp": ("digit-recognizer/digit-recognizer-train.csv", {"target": "label"})}

def sh(*a):
    return subprocess.run(a, capture_output=True, text=True)

def token():
    r = sh("docker", "exec", CONT(1), "printenv", "STORM_TOKEN_CLIENT")
    if r.returncode or not r.stdout.strip():
        sys.exit(f"no pude leer STORM_TOKEN_CLIENT de {CONT(1)}: {r.stderr.strip()[:120]}")
    return r.stdout.strip()

TOK = None

def call(method, path, body=None, timeout=5):
    """Prueba cada meta hasta que alguno responda con autoridad (no not_leader / red)."""
    last = None
    for n in NODES:
        req = urllib.request.Request(f"http://127.0.0.1:{PORT(n)}{path}", method=method,
              data=None if body is None else json.dumps(body).encode(),
              headers={"Authorization": f"Bearer {TOK}", "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                data = r.read()
                return r.status, (json.loads(data) if data else None)
        except urllib.error.HTTPError as e:
            data = json.loads(e.read() or b"{}")
            if e.code == 503 and data.get("error") in ("not_leader", "node_unavailable"):
                last = (e.code, data); continue
            return e.code, data
        except OSError as e:
            last = (0, {"error": "red", "detail": str(e)[:60]})
    return last

def wait_workers(n, limit=90):
    t0 = time.time()
    while time.time() - t0 < limit:
        st, ws = call("GET", "/v1/workers")
        if st == 200 and len([w for w in ws or [] if w.get("status") == "ALIVE"]) >= n:
            print(f"== {n} workers ALIVE en {time.time()-t0:.1f}s")
            return 0
        time.sleep(1)
    print(f"== timeout: menos de {n} workers ALIVE tras {limit}s")
    return 1

def main():
    global TOK
    if len(sys.argv) > 2 and sys.argv[1] == "--wait-workers":
        TOK = token()
        return wait_workers(int(sys.argv[2]))
    algo = sys.argv[1] if len(sys.argv) > 1 else "linear_regression"
    rel, params = DATASETS[algo]
    TOK = token()

    # el dataset se siembra DESDE el contenedor (montaje de solo lectura en /seed/datasets)
    t = sh("docker", "exec", CONT(1), "sh", "-c", f"test -f /seed/datasets/{rel}")
    if t.returncode:
        sys.exit(f"/seed/datasets/{rel} no existe en {CONT(1)}: ¿se monta datasets/ en cluster_up.sh?")

    st, ws = call("GET", "/v1/workers")
    alive = [w["hostname"] for w in (ws or []) if w.get("status") == "ALIVE"] if st == 200 else []
    print(f"== workers: http {st}, ALIVE={sorted(alive)}")

    ds = str(uuid.uuid4())
    t0s = time.time()
    r = sh("docker", "exec", CONT(1), "storm-blobctl", "seed-dataset", "-id", ds, "-name", f"smoke-{ds[:8]}",
           "-file", f"/seed/datasets/{rel}", "-format", rel.rsplit('.', 1)[1], "-path", rel)
    print(f"== dataset sembrado en {time.time()-t0s:.1f}s: {(r.stdout or r.stderr).strip()[:200]}")
    if r.returncode: sys.exit(1)

    job = str(uuid.uuid4())
    st, r = call("POST", "/v1/jobs", {"id": job, "dataset_id": ds, "algorithm": algo, "params": params})
    print(f"== job {job[:8]}: http {st} {'' if st < 300 else r}")
    if st >= 300: sys.exit(1)

    t0, last = time.time(), None
    while time.time() - t0 < 120:
        st, j = call("GET", f"/v1/jobs/{job}")
        cur = (j or {}).get("status"), (j or {}).get("worker"), (j or {}).get("attempt"), (j or {}).get("error_code")
        if cur != last:
            print(f"   +{time.time()-t0:5.1f}s status={cur[0]} worker={cur[1]} attempt={cur[2]} error_code={cur[3]}")
            last = cur
        if cur[0] in ("SUCCEEDED", "FAILED"):
            break
        time.sleep(0.5)
    if j:
        print(f"== tiempos: created={j.get('created_at')} started={j.get('started_at')} finished={j.get('finished_at')}")
    print(f"== resumen: status={last[0]} worker={last[1]} attempt={last[2]} metrics={json.dumps((j or {}).get('metrics'))[:80]} model_id={(j or {}).get('model_id')}")
    holders = []
    for n in NODES:  # inventario real de cada store (rol node)
        r = sh("docker", "exec", CONT(n), "storm-blobctl", "ls", f"n{n}", f"models/{job}/")
        try:
            blobs = json.loads(r.stdout).get("blobs", [])
        except ValueError:
            blobs = []
        if blobs:
            holders.append(f"n{n}")
            print(f"== artefacto en n{n}: {blobs[0]['key']} ({blobs[0]['size']} bytes)")
    print(f"== réplicas del artefacto: {len(holders)} {holders}")
    return 0 if last[0] == "SUCCEEDED" else 1

sys.exit(main())
