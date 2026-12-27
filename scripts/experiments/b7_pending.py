#!/usr/bin/env python3
"""Escenarios que el informe declaraba sin medir. Predicciones escritas ANTES de ejecutar.

Uso (desde la raíz, con la imagen construida):
  python3 scripts/experiments/b7_pending.py --list
  python3 scripts/experiments/b7_pending.py all
  python3 scripts/experiments/b7_pending.py runners5 nodos

CADA escenario borra el estado del clúster (cluster_fresh.sh). Resultados en experiments/fase3/.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import traceback
import uuid
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import api_lib as L  # noqa: E402

OUT = Path("experiments/fase3")
DIGITS = "digit-recognizer/digit-recognizer-train.csv"
REASSIGN_S = (5.0, 12.0)  # lease de 7 s desde el último latido, más una posible elección
EVENTS = ("job_assigned", "attempt_dropped", "job_fail", "job_abandoned", "worker_expired",
          "became_leader", "self_lease_expired")
RUNNERS = ('for p in /proc/[0-9]*; do grep -qa "storm[.]worker[.]run" $p/cmdline 2>/dev/null '
           '&& {action} && echo X; done; true')

# escenario -> (jobs simultáneos, descripción)
SCENARIOS = {
    "par-ww": (2, "mueren dos procesos worker con un job cada uno"),
    "par-aa": (2, "mueren dos procesos api"),
    "par-sw": (1, "muere un store y el worker que entrena"),
    "par-sa": (1, "mueren un store y un api"),
    "par-wa": (1, "muere el worker que entrena y un api de otro nodo"),
    "par-ms": (1, "muere el meta líder y un store de otro nodo"),
    "nodos": (2, "caen el nodo del líder y otro nodo que entrena"),
    "runners2": (2, "mueren dos runners a la vez"),
    "runners5": (5, "mueren los cinco runners a la vez (hueco del intento perdido)"),
    "f3": (1, "300 ms de retraso en el tráfico saliente del nodo que entrena"),
    "f4": (1, "20 % de pérdida en el tráfico saliente del nodo que entrena"),
}


def runners(n: int, kill: bool) -> int:
    action = "kill -9 ${p#/proc/}" if kill else "true"
    r = L.sh("docker", "exec", L.CONT(n), "sh", "-c", RUNNERS.format(action=action), timeout=20)
    return r.stdout.count("X")


def node_of(job: dict) -> int:
    return int(job["worker"][1:])


def other(exclude: set[int]) -> int:
    return next(n for n in L.NODES if n not in exclude)


def fresh() -> str:
    subprocess.run(["bash", "scripts/cluster_fresh.sh"], check=True)
    token = L.env_token()
    if L.wait_ready(token) is None:
        raise RuntimeError("el clúster no quedó listo")
    return token


def register(client: L.Failover, name: str, path: str) -> L.Op:
    return client.call("POST", "/datasets", {"name": name, "path": path})


def start_jobs(client: L.Failover, ds: str, count: int) -> list[str]:
    ids = []
    for i in range(count):
        op = client.call("POST", "/jobs", {"dataset_id": ds, "algorithm": "mlp", "target": "label"},
                         {"Idempotency-Key": f"b7-{uuid.uuid4()}"})
        if not op.ok:
            raise RuntimeError(f"POST /jobs: {op.status} {op.resp.body}")
        ids.append(op.resp.body["id"])
    return ids


def wait_in_flight(client: L.Failover, ids: list[str]) -> dict[str, dict]:
    limit = time.monotonic() + 120
    while time.monotonic() < limit:
        jobs = {i: client.call("GET", f"/jobs/{i}").resp.body for i in ids}
        if all(j.get("status") == "RUNNING" for j in jobs.values()):
            if all(runners(node_of(j), kill=False) for j in jobs.values()):
                return jobs
        time.sleep(0.5)
    raise RuntimeError("los jobs no llegaron a estar en ejecución a la vez")


def inject(name: str, jobs: dict[str, dict], token: str) -> tuple[list[str], set[str]]:
    """Devuelve (acciones realizadas, ids de jobs cuyo intento se pierde)."""
    ids = list(jobs)
    first = node_of(jobs[ids[0]])
    lead = L.leader(token)
    if lead is None:
        raise RuntimeError("sin líder antes de inyectar")
    on = lambda n: {i for i, j in jobs.items() if node_of(j) == n}  # noqa: E731
    done: list[str] = [f"líder=n{lead}", "workers=" + ",".join(j["worker"] for j in jobs.values())]

    def kill(n: int, proc: str) -> None:
        L.kill_proc(n, proc)
        done.append(f"kill n{n}:{proc}")

    if name == "par-ww":
        nodes = [node_of(jobs[i]) for i in ids]
        for n in nodes:
            kill(n, "worker")
        return done, set(ids)
    if name == "par-aa":
        kill(1, "api")
        kill(2, "api")
        return done, set()
    if name == "par-sw":
        kill(other({first}), "store")
        kill(first, "worker")
        return done, set(ids)
    if name == "par-sa":
        kill(1, "store")
        kill(2, "api")
        return done, set()
    if name == "par-wa":
        kill(first, "worker")
        kill(other({first}), "api")
        return done, set(ids)
    if name == "par-ms":
        kill(lead, "meta")
        kill(other({lead}), "store")
        return done, set()
    if name == "nodos":
        target = next(node_of(j) for j in jobs.values() if node_of(j) != lead)
        for n in (lead, target):
            L.kill_node(n)
            done.append(f"docker kill n{n}")
        return done, on(lead) | on(target)
    if name in ("runners2", "runners5"):
        # en paralelo: la muerte tiene que ser simultánea
        nodes = [node_of(j) for j in jobs.values()]
        cmd = RUNNERS.format(action="kill -9 ${p#/proc/}")
        procs = [subprocess.Popen(["docker", "exec", L.CONT(n), "sh", "-c", cmd],
                                  stdout=subprocess.PIPE, text=True) for n in nodes]
        killed = sum(p.communicate(timeout=30)[0].count("X") for p in procs)
        done.append(f"runners muertos={killed} en {nodes}")
        if killed != len(nodes):
            raise RuntimeError(f"se esperaba matar {len(nodes)} runners, fueron {killed}")
        return done, set(ids)
    if name in ("f3", "f4"):
        script = ["scripts/faults/f3_slow.sh", f"n{first}", "delay", "300"] if name == "f3" \
            else ["scripts/faults/f4_loss.sh", f"n{first}", "20"]
        subprocess.run(["bash", *script], check=True, env={**os.environ, "STORM_NETEM_MODE": "image"})
        done.append(" ".join(script))
        return done, set()
    raise ValueError(name)


def follow(client: L.Failover, ids: list[str], t0: int) -> tuple[dict, dict, list]:
    """Sigue los jobs hasta que terminan. Devuelve (jobs, ms hasta attempt 2, lecturas fallidas)."""
    jobs: dict[str, dict] = {}
    second: dict[str, int] = {}
    failed: list = []
    limit = time.monotonic() + 420
    while time.monotonic() < limit:
        for i in ids:
            op = client.call("GET", f"/jobs/{i}")
            if not op.ok:
                failed.append({"ms": op.t0 - t0, "status": op.status, "attempts": op.attempts})
                continue
            jobs[i] = op.resp.body
            if jobs[i]["attempt"] >= 2 and i not in second:
                second[i] = L.now_ms() - t0
        if len(jobs) == len(ids) and all(j["status"] in ("SUCCEEDED", "FAILED") for j in jobs.values()):
            break
        time.sleep(0.25)
    return jobs, second, failed


def live_stores() -> set[str]:
    return {f"n{n}" for n in L.NODES if L.health_procs(n).get("store")}


def replicas_ok(token: str, paths: list[str]) -> tuple[bool, dict]:
    seen: dict = {}
    limit = time.monotonic() + 60
    while True:
        alive = live_stores()
        ok = True
        for p in paths:
            body = L.meta_get(p, token) or {}
            reps = body.get("replicas") or (body.get("artifact") or {}).get("replicas") or []
            seen[p] = reps
            ok = ok and len(set(reps) & alive) >= 3
        if ok or time.monotonic() > limit:
            return ok, {"vivos": sorted(alive), "registro": seen}
        time.sleep(1)


def infer(client: L.Failover, model_id: str) -> int:
    path = f"/inference/{model_id}"
    op = client.call("POST", path, {"features": {}})
    missing = L.parse_missing_features(op.resp.detail() if op.resp else "")
    if not missing:
        return op.status
    return client.call("POST", path, {"features": {f: 0 for f in missing}}).status


def logs() -> list[str]:
    out = []
    for n in L.NODES:
        r = L.sh("docker", "logs", L.CONT(n), timeout=60)  # también sirve en nodos parados
        out += [f"n{n} {ln}" for ln in (r.stdout + r.stderr).splitlines()
                if any(f'"{e}"' in ln for e in EVENTS)]
    return out


def run(name: str) -> dict:
    count, what = SCENARIOS[name]
    print(f"\n=== {name}: {what} ===", flush=True)
    rec: dict = {"scenario": name, "what": what, "started": datetime.now().isoformat(), "checks": []}

    def check(prediction: str, ok: bool, observed) -> None:
        rec["checks"].append({"prediction": prediction, "ok": bool(ok), "observed": observed})
        print(f"  {'OK   ' if ok else 'FALLA'} {prediction}  -> {observed}", flush=True)

    try:
        token = fresh()
        client = L.Failover(failover_503=True)
        op = register(client, "digits-train", DIGITS)
        if not op.ok:
            raise RuntimeError(f"registro: {op.status} {op.resp.body}")
        ds = op.resp.body["id"]
        ids = start_jobs(client, ds, count)
        before = wait_in_flight(client, ids)
        t0 = L.now_ms()
        rec["injected"], hit = inject(name, before, token)
        jobs, second, failed = follow(client, ids, t0)
        rec["jobs"], rec["attempt2_ms"] = jobs, second

        check("todos los jobs acaban SUCCEEDED",
              len(jobs) == count and all(j["status"] == "SUCCEEDED" for j in jobs.values()),
              [f"{j['status']}/{j.get('error_code')}" for j in jobs.values()])
        check("ninguna lectura del cliente falla (conmutando entre api)", not failed, failed[:5] or 0)
        if name != "f4":  # con pérdida no se predice si vence un lease
            want = {i: 2 if i in hit else 1 for i in ids}
            check("attempt 2 solo en los jobs cuyo intento se perdió",
                  all(jobs.get(i, {}).get("attempt") == want[i] for i in ids),
                  [(want[i], jobs.get(i, {}).get("attempt")) for i in ids])
        if hit:
            secs = [round(second[i] / 1000, 2) for i in hit if i in second]
            check(f"reasignación entre {REASSIGN_S[0]} y {REASSIGN_S[1]} s",
                  len(secs) == len(hit) and all(REASSIGN_S[0] <= s <= REASSIGN_S[1] for s in secs), secs)
        models = client.call("GET", "/models").resp.body or []
        per_job = [sum(1 for m in models if m["job_id"] == i) for i in ids]
        check("exactamente un modelo por job", per_job == [1] * count, per_job)

        mids = [m["id"] for m in models if m["job_id"] in ids]
        ok, seen = replicas_ok(token, [f"/v1/datasets/{ds}"] + [f"/v1/models/{m}" for m in mids])
        check("dataset y modelos con 3 réplicas en store vivos (≤ 60 s)", ok, seen)
        active = [m["id"] for m in (client.call("GET", "/models").resp.body or []) if m["is_active"]]
        status = infer(client, active[0]) if active else 0
        check("inferencia 200 sobre el modelo activo", status == 200, status)
        op = register(client, "mpg-tras-fallo", "auto-mpg/auto-mpg.csv")
        check("se puede registrar un dataset nuevo tras el fallo", op.status == 201, op.status)
    except Exception as e:  # un fallo del instrumento no es un resultado
        rec["instrument_error"] = f"{type(e).__name__}: {e}"
        traceback.print_exc()
    finally:
        if name in ("f3", "f4"):
            subprocess.run(["bash", "scripts/faults/f7_heal.sh"],
                           env={**os.environ, "STORM_NETEM_MODE": "image"})
        rec["events"] = logs()
        OUT.mkdir(parents=True, exist_ok=True)
        path = OUT / f"{name}-{datetime.now():%Y%m%dT%H%M%S}.json"
        path.write_text(json.dumps(rec, indent=1, ensure_ascii=False))
        print(f"  guardado en {path}")
    return rec


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("scenarios", nargs="*")
    ap.add_argument("--list", action="store_true")
    a = ap.parse_args()
    if a.list or not a.scenarios:
        for k, (n, d) in SCENARIOS.items():
            print(f"{k:10} {n} job(s): {d}")
        return 0
    names = list(SCENARIOS) if a.scenarios == ["all"] else a.scenarios
    unknown = [n for n in names if n not in SCENARIOS]
    if unknown:
        ap.error(f"escenario desconocido: {unknown}")
    results = [run(n) for n in names]
    print("\n=== RESUMEN ===")
    for r in results:
        if "instrument_error" in r:
            print(f"{r['scenario']:10} ERROR DEL INSTRUMENTO: {r['instrument_error']}")
        else:
            bad = [c["prediction"] for c in r["checks"] if not c["ok"]]
            print(f"{r['scenario']:10} {len(r['checks']) - len(bad)}/{len(r['checks'])}" +
                  (f"  fallan: {bad}" if bad else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
