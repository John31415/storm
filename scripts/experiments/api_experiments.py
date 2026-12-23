#!/usr/bin/env python3
"""Campaña del Bloque 5: la API pública sobre el clúster real (docs/EXPERIMENTOS_BLOQUE_5.md).

Uso:  python3 scripts/experiments/api_experiments.py <escenario> [--ttl-ms 1000] [--dataset auto-mpg]
Escenarios: control a0 a1 a2 a3 a3d d1 d2 d3 d4 a5 a6 a7     (ejecutar `control` primero)

Los rangos de PRED son los del documento de predicciones, fijados ANTES de medir: no se tocan.
Cada ejecución imprime un veredicto por predicción y guarda JSON en experiments/fase2/api/.
"""
from __future__ import annotations

import argparse
import json
import random
import re
import statistics
import sys
import threading
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import api_lib as L  # noqa: E402
from api_lib import (CONT, NODES, Failover, Load, api_url, exactly_once, meta_get, now_ms,  # noqa: E402
                     request, violations)

# id: (mín, máx, descripción). Idéntico a docs/EXPERIMENTOS_BLOQUE_5.md §1.
PRED = {
    "P0.1": (39, 39, "comprobaciones OK de 3 humos"),
    "P0.2": (0.5, 10, "GET /healthz p50 ms"),
    "P0.3": (4, 60, "GET /jobs/{id} p50 ms"), "P0.4": (0, 150, "GET /jobs/{id} p95 ms"),
    "P0.5": (3, 40, "inferencia p50 ms"), "P0.6": (0, 120, "inferencia p95 ms"),
    "P1.1": (0, 0, "operaciones fallidas"), "P1.2": (0, 100, "p95 intentos con error de conexión ms"),
    "P1.3": (0, 0, "violaciones exactamente-una-vez"), "P1.4": (0, 0, "jobs sin SUCCEEDED"),
    "P1.5": (2, 20, "s hasta api sano"), "P1.6": (1, 1, "cabecera stats == n1"),
    "P1.7": (0, 1000, "latencia máx en ventana ms"),
    "P2.1": (0, 0, "operaciones fallidas"), "P2.2": (300, 3000, "latencia máx en [kill,+10s] ms"),
    "P2.3": (0, 0, "operaciones > 5000 ms"), "P2.4": (0, 0, "violaciones exactamente-una-vez"),
    "P2.5": (0, 0, "jobs sin SUCCEEDED"), "P2.6": (1, 15, "s hasta seguidor"),
    "P3.1": (200, 200, "deploy status"), "P3.2": (30, 3000, "deploy ms"),
    "P3.3": (1, 1, "predicción == referencia"), "P3.4": (1, 1, "sha caché == checksum"),
    "P3.5": (503, 503, "deploy con 3 réplicas caídas: status"), "P3.6": (1, 1, "activo sin cambios"),
    "Pd.1": (0, 0, "operaciones fallidas"), "Pd.2": (0, 3500, "latencia máx en ventana ms"),
    "Pd.3": (0, 0, "violaciones exactamente-una-vez"), "Pd.4": (1, 1, "ciclo completo OK"),
    "Pd.5": (8, 60, "s hasta SUCCEEDED del ciclo"), "Pd.6": (5, 15, "s hasta registro reparado"),
    "Pd.7": (1, 1, "réplicas del dataset ⊆ vivos"), "Pd.8": (1, 1, "cabecera stats exacta"),
    "P5.1": (8, 8, "ensayos F8 con clave con 1 job"), "P5.2": (4, 4, "ensayos F8 sin clave con 2 jobs"),
    "P5.3": (1, 1, "F9 misma clave: 1 id y 10×201"), "P5.4": (1, 1, "registros concurrentes 201"),
    "P5.5": (4, 4, "registros concurrentes 409"), "P5.6": (3, 4, "blobs huérfanos creados"),
    "P6.1": (300, 700, "ventana mediana ms (TTL 1000)"), "P6.2": (0, 1150, "ventana máx ms (TTL 1000)"),
    "P6.3": (0, 100, "mismo nodo: ms hasta servir el nuevo"), "P6.4": (0, 200, "ventana máx ms (TTL 0)"),
    "P7.1": (0, 0, "inferencias ≤25 s con estado ≠200"), "P7.2": (4500, 6000, "latencia p50 ms en ≤25 s"),
    "P7.3": (1, 1, "fracción 503 cluster_unavailable en ≥36 s"),
    "P7.4": (4500, 6000, "GET /jobs: p50 ms (-1 si alguno no fue 503)"), "P7.5": (1, 20, "s hasta inferencia <500 ms"),
    # Escritas DESPUÉS de ver A7 (declarado): predicciones sobre el arreglo del modo degradado (A7').
    "P7.6": (0, 1, "A7': inferencias ≤25 s con latencia > 1000 ms"),
    "P7.7": (0, 500, "A7': 503 de ≥36 s, p50 ms (-1 si alguno no fue 503 cluster_unavailable)"),
    "PC.1": (1, 1, "fracción de fallos contra api caído"), "PC.2": (1, 1, "fantasmas detectados"),
    "PC.3": (1, 1, "TTL real == esperado"),
}
VERDICTS: list[dict] = []
OUT = Path("experiments/fase2/api")


def judge(pid: str, value, note: str = "") -> None:
    base = pid.split("[")[0]
    lo, hi, desc = PRED[base]
    if value is None:
        verdict = "NO EVALUABLE"
    else:
        verdict = "OK" if lo <= value <= hi else "FUERA"
    VERDICTS.append({"id": pid, "pred": [lo, hi], "obs": value, "verdict": verdict, "desc": desc, "note": note})
    shown = f"{value:.1f}" if isinstance(value, float) else str(value)
    print(f"  {verdict:<12} {pid:<10} pred=[{lo}, {hi}] obs={shown}  ({desc}) {note}")


class Ctx:
    def __init__(self, a):
        self.a = a
        self.token = L.env_token()
        self.fo = Failover(start=1)
        files = sorted(p for p in (Path("datasets") / a.dataset).glob("*") if p.suffix in (".csv", ".jsonl"))
        if not files:
            raise SystemExit(f"no hay csv/jsonl en datasets/{a.dataset}")
        self.rel = f"{a.dataset}/{files[0].name}"

    # --- operaciones de alto nivel por la API pública ---
    def register(self, fo=None) -> str:
        op = (fo or self.fo).call("POST", "/datasets", {"name": f"exp5-{uuid.uuid4().hex[:8]}", "path": self.rel})
        if not op.ok:
            raise RuntimeError(f"registro de dataset falló: {op.status} {op.resp.body if op.resp else ''}")
        return op.resp.body["id"]

    def job_body(self, ds, **extra):
        b = {"dataset_id": ds, "algorithm": self.a.algorithm, **extra}
        if self.a.target:
            b["target"] = self.a.target
        return b

    def wait_job(self, jid, fo=None, timeout=120):
        t0 = time.monotonic()
        job = None
        while time.monotonic() - t0 < timeout:
            op = (fo or self.fo).call("GET", f"/jobs/{jid}")
            if op.ok:
                job = op.resp.body
                if job["status"] in ("SUCCEEDED", "FAILED"):
                    return job, time.monotonic() - t0
            time.sleep(0.5)
        return job, time.monotonic() - t0

    def make_models(self, ds, n=1):
        """n jobs en paralelo sobre el mismo dataset y algoritmo -> n modelos (versiones)."""
        ids = []
        for _ in range(n):
            key = uuid.uuid4().hex
            op = self.fo.call("POST", "/jobs", self.job_body(ds), {"Idempotency-Key": key})
            if not op.ok:
                raise RuntimeError(f"POST /jobs falló: {op.status} {op.resp.body if op.resp else ''}")
            ids.append(op.resp.body["id"])
        models = []
        for jid in ids:
            job, _ = self.wait_job(jid)
            if not job or job["status"] != "SUCCEEDED":
                raise RuntimeError(f"el job {jid} no terminó bien: {job}")
            models.append(job["model_id"])
        return models

    def features(self, node, model_id) -> dict:
        r = request("POST", api_url(node) + f"/inference/{model_id}", {"features": {}})
        names = L.parse_missing_features(r.detail())
        if r.status != 422 or not names:
            raise RuntimeError(f"no pude descubrir las features: {r.status} {r.body}")
        return {k: 1.0 for k in names}

    def predict(self, node, model_id, feats, timeout=30):
        return request("POST", api_url(node) + f"/inference/{model_id}", {"features": feats}, timeout=timeout)

    def drain(self, timeout=120):
        t0 = time.monotonic()
        while time.monotonic() - t0 < timeout:
            op = self.fo.call("GET", "/jobs")
            if op.ok and not [j for j in op.resp.body if j["status"] in ("PENDING", "RUNNING")]:
                return True
            time.sleep(2)
        print("  AVISO: no se drenó el trabajo pendiente antes de empezar")
        return False

    def jobs_since(self, since_ms, fo=None):
        op = (fo or self.fo).call("GET", "/jobs")
        if not op.ok:
            return []
        return [j for j in op.resp.body if (L.parse_iso_ms(j["created_at"]) or 0) >= since_ms]


def save(name: str, data: dict) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    path = OUT / f"{name}-{time.strftime('%Y%m%dT%H%M%S')}.json"
    path.write_text(json.dumps({"verdicts": VERDICTS, "data": data}, indent=1, default=str))
    bad = [v for v in VERDICTS if v["verdict"] == "FUERA"]
    print(f"\n  guardado: {path}   FUERA de predicción: {len(bad)}/{len(VERDICTS)}")


# --- control -----------------------------------------------------------------------------------------


def check_image(n: int = 1) -> bool:
    ok = L.image_has(n, "serving/warmup.py")
    if not ok:
        print("  AVISO: la imagen NO contiene serving/warmup.py: está desactualizada. "
              "Ejecuta `bash scripts/build_image.sh` y repite; los resultados de esta ejecución "
              "no sirven para la precarga.")
    return ok


def s_control(c: Ctx):
    check_image()
    expected = str(c.a.ttl_ms)
    got = L.api_env(1, "STORM_API_ACTIVE_TTL_MS")
    judge("PC.3", 1 if got == expected else 0, f"entorno real={got!r} esperado={expected!r}")
    c.drain()
    L.kill_proc(5, "api")
    time.sleep(0.5)
    pinned = Failover(nodes=[5], overall=0.0)
    ops = [pinned.call("GET", "/jobs") for _ in range(20)]
    judge("PC.1", sum(1 for o in ops if not o.ok) / len(ops))
    L.start_proc(5, "api")
    print(f"  api n5 revivido en {L.wait_healthy(5, 'api')} s")
    ds = c.register()
    since = now_ms() - 1000
    ids = []
    for _ in range(2):  # dos POST SIN clave; solo «aceptamos» el primero
        op = c.fo.call("POST", "/jobs", c.job_body(ds))
        ids.append(op.resp.body["id"])
    present = [j["id"] for j in c.jobs_since(since)]
    rep = exactly_once({ids[0]}, {ids[0]}, present)
    judge("PC.2", len(rep["phantom"]))
    c.drain()
    save("control", {"ttl_real": got, "pinned_failed": sum(1 for o in ops if not o.ok), "report": rep})


# --- A0 ------------------------------------------------------------------------------------------------


def s_a0(c: Ctx):
    import subprocess
    ok = 0
    for _ in range(3):
        r = subprocess.run([sys.executable, "scripts/smoke_api.py", "--dataset", c.a.dataset,
                            "--algorithm", c.a.algorithm, "--target", c.a.target or ""],
                           capture_output=True, text=True, timeout=300)
        m = re.search(r"(\d+)/(\d+) comprobaciones", r.stdout)
        ok += int(m.group(1)) if m else 0
    judge("P0.1", ok)
    c.drain()
    ds = c.register()
    (mid,) = c.make_models(ds)
    jid = c.fo.call("GET", "/jobs").resp.body[-1]["id"]
    assert request("POST", api_url(1) + f"/models/{mid}/deploy").status == 200
    feats = c.features(1, mid)
    health = [request("GET", api_url(1) + "/healthz").ms for _ in range(200)]
    reads = [request("GET", api_url(1) + f"/jobs/{jid}").ms for _ in range(200)]
    infs = [c.predict(1, mid, feats) for _ in range(100)]
    judge("P0.2", L.pct(health, 0.5))
    judge("P0.3", L.pct(reads, 0.5)); judge("P0.4", L.pct(reads, 0.95))
    judge("P0.5", L.pct([r.ms for r in infs], 0.5), f"estados={sorted({r.status for r in infs})}")
    judge("P0.6", L.pct([r.ms for r in infs], 0.95))
    save("a0", {"health": L.summarize(health), "get_job": L.summarize(reads),
                "inference": L.summarize([r.ms for r in infs]), "smoke_ok": ok})


# --- escenarios con carga y fallo --------------------------------------------------------------------------


def repair_wait(c: Ctx, live: set[int], ts_ms: int, timeout=40):
    """Segundos desde ts hasta que TODO el registro de réplicas ⊆ vivos con >= 3 distintas."""
    names = {f"n{n}" for n in live}
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        models = meta_get("/v1/models", c.token) or []
        datasets = meta_get("/v1/datasets", c.token) or []
        reps = [set((m.get("artifact") or {}).get("replicas") or []) for m in models]
        reps += [set(d.get("replicas") or []) for d in datasets if d.get("blob_key")]
        if reps and all(r <= names and len(r) >= 3 for r in reps):
            return (now_ms() - ts_ms) / 1000
        time.sleep(0.5)
    return None


def run_cycle(c: Ctx, fo: Failover) -> dict:
    out: dict = {"ok": False, "step": "registro"}
    t0 = time.monotonic()
    op = fo.call("POST", "/datasets", {"name": f"cyc-{uuid.uuid4().hex[:8]}", "path": c.rel})
    if not op.ok:
        return {**out, "status": op.status}
    ds = op.resp.body["id"]
    out["dataset_id"] = ds
    meta_ds = meta_get(f"/v1/datasets/{ds}", c.token) or {}
    out["replicas"] = meta_ds.get("replicas")
    key = uuid.uuid4().hex
    out["step"] = "job"
    op = fo.call("POST", "/jobs", c.job_body(ds), {"Idempotency-Key": key})
    out["job_id"] = L.expected_job_id(key)
    if not op.ok:
        return {**out, "status": op.status}
    job, secs = c.wait_job(out["job_id"], fo)
    out["job_secs"] = secs
    out["step"] = "esperar job"
    if not job or job["status"] != "SUCCEEDED":
        return {**out, "job": job}
    out["step"] = "deploy"
    op = fo.call("POST", f"/models/{job['model_id']}/deploy")
    if not op.ok:
        return {**out, "status": op.status}
    out["step"] = "inferencia"
    probe = fo.call("POST", f"/inference/{job['model_id']}", {"features": {}}, ok_codes=(422,))
    names = L.parse_missing_features(probe.resp.detail()) if probe.resp else []
    op = fo.call("POST", f"/inference/{job['model_id']}", {"features": {k: 1.0 for k in names}})
    out["ok"] = bool(op.ok and names)
    out["step"] = "fin"
    out["total_secs"] = time.monotonic() - t0
    return out


def fault_scenario(c: Ctx, name: str, pmap: dict, start_node: int, fault, revive, *, cycle=False,
                   live_stores: set[int] | None = None, live_apis: list[int] | None = None,
                   expect_missing: set[str] | None = None, hold_s: float = 15, fault_at: float = 5):
    c.drain()
    ds = c.register()
    t_begin = now_ms()
    load = Load(Failover(start=start_node), ds, target=c.a.target or None)
    load.start()
    time.sleep(fault_at)
    info = fault()
    ts = info["ts"]
    print(f"  fallo inyectado: {info}")
    data: dict = {"fault": info}
    cyc = None
    if cycle:
        time.sleep(3)
        cyc = run_cycle(c, Failover(start=start_node))
        data["cycle"] = cyc
        print(f"  ciclo: {cyc}")
    if live_stores is not None:
        data["repair_s"] = repair_wait(c, live_stores, ts)
    if live_apis is not None and expect_missing is not None:
        st = Failover(nodes=live_apis).call("GET", "/inference/stats")
        got = {x for x in (st.resp.headers.get("x-storm-stats-missing", "") if st.resp else "").split(",") if x}
        data["stats_missing"] = sorted(got)
        data["stats_ms"] = st.ms
        data["stats_ok"] = 1 if (st.ok and got == expect_missing) else 0
    remaining = hold_s - (now_ms() - ts) / 1000
    if remaining > 0:
        time.sleep(remaining)
    rev = revive()
    data["revive"] = rev
    L.wait_ready(c.token)
    time.sleep(3)
    load.stop()
    stop_ms = now_ms()
    # esperar a que todo lo aceptado termine
    deadline = time.monotonic() + 90
    present = []
    while True:
        present = c.jobs_since(t_begin - 1000)
        mine = [j for j in present if j["id"] in load.attempted]
        if all(j["status"] in ("SUCCEEDED", "FAILED") for j in mine) or time.monotonic() > deadline:
            break
        time.sleep(2)
    other = {cyc["job_id"]} if cyc and cyc.get("job_id") else set()
    rep = exactly_once(set(load.attempted), load.accepted, [j["id"] for j in present], other)
    unfinished = [j["id"] for j in present if j["id"] in load.attempted and j["status"] != "SUCCEEDED"]
    lr = L.load_report(load.ops, fault_ms=ts)
    data.update(load=lr, exactly_once=rep, unfinished=unfinished,
                jobs=[{k: j.get(k) for k in ("id", "worker", "attempt", "status", "created_at", "started_at",
                                             "finished_at", "error_code")} for j in present])
    judge(pmap["failed"], lr["failed"], str(lr["failed_detail"][:3]))
    if "status0" in pmap:
        judge(pmap["status0"], lr["status0_attempt_ms"]["p95"])
    if "window" in pmap:
        judge(pmap["window"], lr["window_max_ms"])
    if "over5" in pmap:
        judge(pmap["over5"], lr["over_5s"])
    judge(pmap["viol"], violations(rep), str({k: v for k, v in rep.items() if v and k in ("lost", "duplicated", "phantom")}))
    if "unfinished" in pmap:
        judge(pmap["unfinished"], len(unfinished))
    if cyc is not None:
        judge(pmap["cycle"], 1 if cyc.get("ok") else 0, f"paso={cyc.get('step')}")
        if "job_secs" in cyc:
            judge(pmap["cycle_secs"], cyc["job_secs"])
        if live_stores is not None and cyc.get("replicas") is not None:
            judge(pmap["ds_replicas"], 1 if set(cyc["replicas"]) <= {f"n{n}" for n in live_stores} else 0, str(cyc["replicas"]))
    if live_stores is not None and "repair" in pmap:
        judge(pmap["repair"], data.get("repair_s"))
    if expect_missing is not None and "stats" in pmap:
        judge(pmap["stats"], data.get("stats_ok"), f"cabecera={data.get('stats_missing')}")
    if "revive_s" in pmap:
        judge(pmap["revive_s"], rev.get("seconds"))
    save(name, data)


def s_a1(c: Ctx):
    pm = {"failed": "P1.1", "status0": "P1.2", "viol": "P1.3", "unfinished": "P1.4", "revive_s": "P1.5",
          "stats": "P1.6", "window": "P1.7"}

    def fault():
        return {"ts": L.kill_proc(1, "api"), "what": "kill -9 n1:api"}

    def revive():
        L.start_proc(1, "api")
        return {"seconds": L.wait_healthy(1, "api")}

    fault_scenario(c, "a1", pm, 1, fault, revive, live_apis=[2, 3, 4, 5], expect_missing={"n1"})


def wait_follower(n: int, token: str, timeout=60):
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        st = L.meta_status(n, token)
        if st and str(st.get("role", "")).lower() == "follower":
            return time.monotonic() - t0
        time.sleep(0.25)
    return None


def s_a2(c: Ctx):
    lead = L.leader(c.token)
    if lead is None:
        raise SystemExit("no hay líder de meta")
    start = 2 if lead == 1 else 1
    pm = {"failed": "P2.1", "window": "P2.2", "over5": "P2.3", "viol": "P2.4", "unfinished": "P2.5", "revive_s": "P2.6"}

    def fault():
        return {"ts": L.kill_proc(lead, "meta"), "what": f"kill -9 n{lead}:meta (líder)"}

    def revive():
        L.start_proc(lead, "meta")
        return {"seconds": wait_follower(lead, c.token)}

    fault_scenario(c, "a2", pm, start, fault, revive)


def dpm(tag: str) -> dict:
    """IDs de predicción de una clase D (el sufijo [tag] solo etiqueta la salida)."""
    return {k: f"{v}[{tag}]" for k, v in {
        "failed": "Pd.1", "window": "Pd.2", "viol": "Pd.3", "cycle": "Pd.4", "cycle_secs": "Pd.5",
        "repair": "Pd.6", "ds_replicas": "Pd.7", "stats": "Pd.8"}.items()}


def s_d1(c: Ctx):
    lead = L.leader(c.token)
    f = lead % 5 + 1
    start = next(n for n in NODES if n not in (lead, f))

    def fault():
        t1 = L.kill_proc(lead, "meta")
        t2 = L.kill_proc(f, "meta")
        return {"ts": min(t1, t2), "what": f"kill -9 meta de n{lead} (líder) y n{f}"}

    def revive():
        for n in (lead, f):
            L.start_proc(n, "meta")
        return {"seconds": max(filter(None, [wait_follower(lead, c.token), wait_follower(f, c.token)]), default=None)}

    fault_scenario(c, "d1", dpm("D1"), start, fault, revive, cycle=True, live_apis=NODES, expect_missing=set())


def s_d2(c: Ctx):
    def fault():
        t1 = L.kill_proc(2, "store"); t2 = L.kill_proc(3, "store")
        return {"ts": min(t1, t2), "what": "kill -9 store de n2 y n3"}

    def revive():
        for n in (2, 3):
            L.start_proc(n, "store")
        return {"seconds": max(filter(None, [L.wait_healthy(2, "store"), L.wait_healthy(3, "store")]), default=None)}

    fault_scenario(c, "d2", dpm("D2"), 1, fault, revive, cycle=True, live_stores={1, 4, 5},
                   live_apis=NODES, expect_missing=set())


def s_d3(c: Ctx):
    def fault():
        a1, b1 = L.kill_node(4)
        a2, b2 = L.kill_node(5)
        return {"ts": b1, "ts_bounds": [a1, b1, a2, b2], "what": "docker kill n4 y n5 (cota: después del 1.º)"}

    def revive():
        for n in (4, 5):
            L.start_node(n)
        return {"seconds": None}

    fault_scenario(c, "d3", dpm("D3"), 4, fault, revive, cycle=True, live_stores={1, 2, 3},
                   live_apis=[1, 2, 3], expect_missing={"n4", "n5"})


def s_d4(c: Ctx):
    lead = L.leader(c.token)
    api_node = 1 if lead != 1 else 2

    def fault():
        t1 = L.kill_proc(api_node, "api"); t2 = L.kill_proc(lead, "meta")
        return {"ts": min(t1, t2), "what": f"kill -9 n{api_node}:api y n{lead}:meta (líder)"}

    def revive():
        L.start_proc(api_node, "api"); L.start_proc(lead, "meta")
        return {"seconds": L.wait_healthy(api_node, "api")}

    live = [n for n in NODES if n != api_node]
    fault_scenario(c, "d4", dpm("D4"), api_node, fault, revive, cycle=True, live_apis=live,
                   expect_missing={f"n{api_node}"})


# --- A3 -----------------------------------------------------------------------------------------------------


def s_a3(c: Ctx):
    image_ok = check_image(2)
    c.drain()
    ds = c.register()
    (m1,) = c.make_models(ds, 1)
    r1 = (meta_get(f"/v1/models/{m1}", c.token) or {}).get("artifact", {})
    R1 = [int(x[1:]) for x in r1.get("replicas", [])]
    x = next(n for n in NODES if n not in R1)   # nodo sin copia y con la caché vacía
    y = R1[2] if len(R1) >= 3 else next(n for n in NODES if n != x)
    print(f"  m1 réplicas={R1} x={x} (despliega con 2 caídas) y={y} (referencia)")
    assert request("POST", api_url(y) + f"/models/{m1}/deploy").status == 200
    feats = c.features(y, m1)
    ref = c.predict(y, m1, feats).body.get("prediction")
    ts = L.kill_proc(R1[0], "store"); L.kill_proc(R1[1], "store")
    dep = request("POST", api_url(x) + f"/models/{m1}/deploy", timeout=30)
    judge("P3.1", dep.status, str(dep.body)[:80] if dep.status != 200 else "")
    judge("P3.2", dep.ms)
    got = c.predict(x, m1, feats)
    judge("P3.3", 1 if got.status == 200 and got.body.get("prediction") == ref else 0, f"ref={ref} got={got.body}")
    digest = r1["checksum"].removeprefix("sha256:")
    sha = L.sh("docker", "exec", CONT(x), "sh", "-c",
               f"sha256sum /data/artifacts/api-cache/{digest}.joblib | cut -d' ' -f1")
    judge("P3.4", 1 if sha.stdout.strip() == digest else 0, f"sha={sha.stdout.strip()[:12]} esperado={digest[:12]}")
    # Diagnóstico (NO es una predicción): segundo despliegue en x, ya con sklearn importado y el
    # artefacto en caché. Separa el coste de arranque en frío del coste de las réplicas caídas.
    warm = request("POST", api_url(x) + f"/models/{m1}/deploy", timeout=30)
    print(f"  diagnóstico: deploy en frío {dep.ms:.0f} ms; repetido en x (caliente) {warm.ms:.0f} ms")
    for n in R1[:2]:
        L.start_proc(n, "store")
    L.wait_ready(c.token)
    save("a3", {"R1": R1, "x": x, "deploy_ms_cold": dep.ms, "deploy_ms_warm": warm.ms,
                "preload_env": L.api_env(x, "STORM_API_PRELOAD_ML"), "image_has_warmup": image_ok})


def s_a3d(c: Ctx):
    """P3.5/P3.6: TODAS las réplicas REGISTRADAS de un modelo caídas (fuera del nivel 2).
    El registro se lee justo antes de matar: la reparación puede haberlo movido (defecto del
    instrumento detectado en la primera ejecución de A3, declarado en el documento)."""
    c.drain()
    ds = c.register()
    m1, m2 = c.make_models(ds, 2)
    assert request("POST", api_url(2) + f"/models/{m1}/deploy").status == 200
    art = (meta_get(f"/v1/models/{m2}", c.token) or {}).get("artifact", {})
    R2 = [int(x[1:]) for x in art.get("replicas", [])]
    z = next(n for n in NODES if n not in R2)
    print(f"  m2 réplicas registradas AHORA={R2}; z={z} despliega m2 con todas ellas caídas")
    for n in R2:
        L.kill_proc(n, "store")
    now_reg = (meta_get(f"/v1/models/{m2}", c.token) or {}).get("artifact", {}).get("replicas", [])
    dep2 = request("POST", api_url(z) + f"/models/{m2}/deploy", timeout=30)
    code = dep2.error_code()
    judge("P3.5", dep2.status if code == "model_artifact_unavailable" else -1,
          f"status={dep2.status} error={code!r} {dep2.ms:.0f} ms body={str(dep2.body)[:120]}")
    models = meta_get("/v1/models", c.token) or []
    act = {m["id"]: m["is_active"] for m in models}
    judge("P3.6", 1 if act.get(m1) and not act.get(m2) else 0, f"registro tras matar={now_reg}")
    for n in R2:
        L.start_proc(n, "store")
    L.wait_ready(c.token)
    save("a3d", {"R2": R2, "registry_after_kill": now_reg, "deploy2": dep2.body, "deploy2_status": dep2.status})


# --- A5 -----------------------------------------------------------------------------------------------------


def orphan_keys(c: Ctx) -> set[str]:
    registered = {d["id"] for d in (meta_get("/v1/datasets", c.token) or [])}
    keys = set()
    for n in NODES:
        for b in (L.inventory(1, n, "datasets/") or []):
            ds = b["key"].split("/")[1]
            if ds not in registered:
                keys.add(b["key"])
    return keys


def s_a5(c: Ctx):
    c.drain()
    ds = c.register()
    t_start = now_ms() - 1000
    keyed_ok = 0
    keys = []
    for _ in range(8):
        key = uuid.uuid4().hex
        keys.append(key)
        L.send_and_abandon("POST", api_url(1) + "/jobs", c.job_body(ds), {"Idempotency-Key": key})  # respuesta perdida
        time.sleep(1.0)
        r = request("POST", api_url(1) + "/jobs", c.job_body(ds), {"Idempotency-Key": key})
        assert r.status == 201, r.body
    unkeyed = []
    for i in range(4):
        params = {"test_size": round(0.21 + 0.01 * i, 2)}
        L.send_and_abandon("POST", api_url(1) + "/jobs", c.job_body(ds, params=params))
        time.sleep(1.0)
        request("POST", api_url(1) + "/jobs", c.job_body(ds, params=params))
        unkeyed.append(params["test_size"])
    time.sleep(1)
    jobs = c.jobs_since(t_start)
    ids = [j["id"] for j in jobs]
    keyed_ok = sum(1 for k in keys if ids.count(L.expected_job_id(k)) == 1)
    judge("P5.1", keyed_ok)
    dup = sum(1 for ts in unkeyed if sum(1 for j in jobs if j["params"].get("test_size") == ts) == 2)
    judge("P5.2", dup)
    # F9: 10 POST concurrentes con la misma clave
    key = uuid.uuid4().hex
    res: list = []
    barrier = threading.Barrier(10)

    def one():
        barrier.wait()
        res.append(request("POST", api_url(1) + "/jobs", c.job_body(ds), {"Idempotency-Key": key}))

    th = [threading.Thread(target=one) for _ in range(10)]
    [t.start() for t in th]; [t.join() for t in th]
    got_ids = {r.body.get("id") for r in res if isinstance(r.body, dict)}
    n201 = sum(1 for r in res if r.status == 201)
    present = [j["id"] for j in c.jobs_since(t_start)].count(L.expected_job_id(key))
    judge("P5.3", 1 if (len(got_ids) == 1 and n201 == 10 and present == 1) else 0, f"ids={len(got_ids)} 201={n201} presentes={present}")
    # F9 registro concurrente del mismo nombre
    before = orphan_keys(c)
    name = f"conc-{uuid.uuid4().hex[:8]}"
    out: list = []
    barrier2 = threading.Barrier(5)

    def reg():
        barrier2.wait()
        out.append(request("POST", api_url(1) + "/datasets", {"name": name, "path": c.rel}))

    th = [threading.Thread(target=reg) for _ in range(5)]
    [t.start() for t in th]; [t.join() for t in th]
    judge("P5.4", sum(1 for r in out if r.status == 201), str(sorted(r.status for r in out)))
    judge("P5.5", sum(1 for r in out if r.status == 409 and r.error_code() == "dataset_already_exists"))
    time.sleep(1)
    new_orphans = orphan_keys(c) - before
    judge("P5.6", len(new_orphans), "limpieza a los 10 min: no se espera")
    c.drain(180)
    save("a5", {"orphans": sorted(new_orphans), "statuses": [r.status for r in out]})


# --- A6 -----------------------------------------------------------------------------------------------------


def s_a6(c: Ctx):
    got = L.api_env(2, "STORM_API_ACTIVE_TTL_MS")
    if got != str(c.a.ttl_ms):
        raise SystemExit(f"el TTL real del api de n2 es {got!r}, no {c.a.ttl_ms}: relanza el clúster con "
                         f"STORM_API_ACTIVE_TTL_MS={c.a.ttl_ms}")
    c.drain()
    ds = c.register()
    m1, m2 = c.make_models(ds, 2)
    models = {m["id"]: m for m in meta_get("/v1/models", c.token) or []}
    if models[m1]["name"] != models[m2]["name"]:
        raise SystemExit("m1 y m2 no son versiones del mismo nombre: A6 no es aplicable")
    assert request("POST", api_url(1) + f"/models/{m1}/deploy").status == 200
    feats = c.features(1, m1)
    cur = m1
    windows, same_node = [], []
    for i in range(20):
        target = m2 if cur == m1 else m1
        # calienta la vista de n2 de `cur` y deja pasar una edad uniforme en [0, 1] s
        for _ in range(20):
            if c.predict(2, cur, feats).status == 200:
                break
            time.sleep(0.05)
        time.sleep(random.uniform(0, 1.0))
        dep = request("POST", api_url(1) + f"/models/{target}/deploy", timeout=30)
        t_ret = time.monotonic()
        if dep.status != 200:
            print(f"  ensayo {i}: deploy {dep.status} {dep.body}")
            continue
        # mismo nodo: el modelo nuevo debe servirse de inmediato
        while True:
            if c.predict(1, target, feats).status == 200:
                same_node.append((time.monotonic() - t_ret) * 1000)
                break
            if time.monotonic() - t_ret > 5:
                same_node.append(5000.0)
                break
            time.sleep(0.02)
        # otro nodo: hasta que la versión anterior deje de servirse (409)
        w = None
        while time.monotonic() - t_ret < 6:
            r = c.predict(2, cur, feats)
            if r.status == 409:
                w = (time.monotonic() - t_ret) * 1000
                break
            time.sleep(0.05)
        windows.append(w if w is not None else 6000.0)
        cur = target
    med = statistics.median(windows)
    if c.a.ttl_ms == 1000:
        judge("P6.1", med); judge("P6.2", max(windows)); judge("P6.3", max(same_node))
    else:
        judge("P6.4", max(windows), f"mediana={med:.0f} ms")
    save("a6", {"ttl_ms": c.a.ttl_ms, "windows_ms": windows, "same_node_ms": same_node})


# --- A7 -----------------------------------------------------------------------------------------------------


def s_a7(c: Ctx):
    c.drain()
    ds = c.register()
    (mid,) = c.make_models(ds)
    assert request("POST", api_url(4) + f"/models/{mid}/deploy").status == 200
    feats = c.features(4, mid)
    assert c.predict(4, mid, feats).status == 200
    stamps = [L.kill_proc(n, "meta") for n in (1, 2, 3)]
    t_kill = max(stamps)
    t0 = time.monotonic()
    infs, jobs = [], []
    stop = threading.Event()

    def inf():
        while not stop.is_set():
            s = time.monotonic() - t0
            r = c.predict(4, mid, feats, timeout=30)
            infs.append((s, r.status, r.ms, r.error_code()))

    def lst():
        while not stop.is_set():
            r = request("GET", api_url(4) + "/jobs", timeout=30)
            jobs.append((time.monotonic() - t0, r.status, r.ms, r.error_code()))

    th = [threading.Thread(target=inf), threading.Thread(target=lst)]
    [t.start() for t in th]
    time.sleep(48)
    stop.set(); [t.join() for t in th]
    early = [x for x in infs if x[0] <= 25]
    late = [x for x in infs if x[0] >= 36]
    slow = [x for x in early if x[2] > 1000]
    print(f"  distribución: {len(early)} inferencias ≤25 s, {len(slow)} con > 1000 ms "
          f"(inicios s: {[round(x[0], 1) for x in slow]}); primeras latencias ms: "
          f"{[round(x[2]) for x in early[:15]]}")
    judge("P7.1", sum(1 for x in early if x[1] != 200), f"n={len(early)}")
    if c.a.after_fix:
        judge("P7.6", len(slow))
        all503 = bool(late) and all(x[1] == 503 and x[3] == "cluster_unavailable" for x in late)
        judge("P7.7", L.pct([x[2] for x in late], 0.5) if all503 else -1, f"n={len(late)}")
    else:
        judge("P7.2", L.pct([x[2] for x in early], 0.5) if early else None)
    judge("P7.3", (sum(1 for x in late if x[1] == 503 and x[3] == "cluster_unavailable") / len(late)) if late else None, f"n={len(late)}")
    allj = all(x[1] == 503 and x[3] == "cluster_unavailable" for x in jobs)
    judge("P7.4", L.pct([x[2] for x in jobs], 0.5) if allj and jobs else -1, f"n={len(jobs)}")
    t_rev = time.monotonic()
    for n in (1, 2, 3):
        L.start_proc(n, "meta")
    rec = None
    while time.monotonic() - t_rev < 60:
        r = c.predict(4, mid, feats, timeout=10)
        if r.status == 200 and r.ms < 500:
            rec = time.monotonic() - t_rev
            break
        time.sleep(0.5)
    judge("P7.5", rec)
    L.wait_ready(c.token)
    save("a7", {"kill_ms": t_kill, "inferences": infs, "jobs": jobs})


SCENARIOS = {"control": s_control, "a0": s_a0, "a1": s_a1, "a2": s_a2, "a3": s_a3, "a3d": s_a3d, "d1": s_d1, "d2": s_d2,
             "d3": s_d3, "d4": s_d4, "a5": s_a5, "a6": s_a6, "a7": s_a7}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario", choices=sorted(SCENARIOS))
    ap.add_argument("--ttl-ms", type=int, default=1000, help="TTL esperado del puntero activo en el clúster")
    ap.add_argument("--dataset", default="auto-mpg")
    ap.add_argument("--algorithm", default="linear_regression")
    ap.add_argument("--target", default="mpg")
    ap.add_argument("--after-fix", action="store_true",
                    help="A7' (tras el arreglo del modo degradado): juzga P7.6/P7.7 en vez de P7.2")
    a = ap.parse_args()
    c = Ctx(a)
    print(f"== {a.scenario}  (TTL esperado {a.ttl_ms} ms, dataset {c.rel})")
    try:
        SCENARIOS[a.scenario](c)
    finally:
        if a.scenario not in ("control", "a0", "a5", "a6"):
            L.wait_ready(c.token)  # deja el clúster sano para el siguiente escenario
    return 1 if any(v["verdict"] == "FUERA" for v in VERDICTS) else 0


if __name__ == "__main__":
    sys.exit(main())
