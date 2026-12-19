#!/usr/bin/env python3
"""Campaña del Bloque 3 (solo stdlib). Implementa P1..P8 de docs/WORKERS.md §10 SIN modificarlas.

Uso:  python3 scripts/experiments/worker_experiments.py <p1|p2|p3|p7|p8|f16> [--n N]
Requiere el clúster levantado (bash scripts/cluster_fresh.sh). Datos crudos en
experiments/fase2/workers/<escenario>-<UTC>.json; por consola solo un bloque `== resumen`.

Instrumento (lección del Bloque 2): el instante del fallo se toma DENTRO del contenedor, en el
mismo `sh -c` que el `kill -9`. Para `docker pause` (F3) se toma en el host justo antes y justo
después de la orden (la orden no pasa por `docker exec`) y se declara como cota.
"""
import json, os, statistics, subprocess, sys, threading, time, urllib.request, urllib.error, uuid, hashlib
from datetime import datetime, timezone

NODES = [1, 2, 3, 4, 5]
CONT = lambda n: f"storm-n{n}-1"
PORT = lambda n: 9000 + n
DS = {"mlp": ("digit-recognizer/digit-recognizer-train.csv", {"target": "label"}),
      "tfidf_logreg": ("ag-news/ag-news-train.jsonl", {"target": "label"}),
      "linear_regression": ("auto-mpg/auto-mpg.csv", {"target": "mpg"})}
TOK = None
RAW = {}
AVOID = set()  # nodos congelados que no se deben sondear


def sh(*a, timeout=30):
    return subprocess.run(a, capture_output=True, text=True, timeout=timeout)


def now_ms():
    return int(time.time() * 1000)


def call(method, path, body=None, timeout=4, only=None):
    last = None
    for n in ([only] if only else [x for x in NODES if x not in AVOID]):
        req = urllib.request.Request(f"http://127.0.0.1:{PORT(n)}{path}", method=method,
                                     data=None if body is None else json.dumps(body).encode(),
                                     headers={"Authorization": f"Bearer {TOK}", "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                d = r.read()
                return r.status, (json.loads(d) if d else None)
        except urllib.error.HTTPError as e:
            d = json.loads(e.read() or b"{}")
            if e.code == 503 and d.get("error") in ("not_leader", "node_unavailable", "no_quorum"):
                last = (e.code, d); continue
            return e.code, d
        except OSError as e:
            last = (0, {"error": "red", "detail": str(e)[:50]})
    return last


def register_dataset(algo):
    rel, _ = DS[algo]
    ds = str(uuid.uuid4())
    size = int(sh("docker", "exec", CONT(1), "stat", "-c", "%s", f"/data/datasets/{rel}").stdout.strip())
    st, r = call("POST", "/v1/datasets", {"id": ds, "name": f"exp-{ds[:8]}", "path": rel, "format": rel.rsplit('.', 1)[1],
                                           "size_bytes": size, "checksum": "sha256:" + hashlib.sha256(rel.encode()).hexdigest(),
                                           "blob_key": f"datasets/{ds}/data"})
    assert st < 300, (st, r)
    return ds


def submit(ds, algo):
    job = str(uuid.uuid4())
    st, r = call("POST", "/v1/jobs", {"id": job, "dataset_id": ds, "algorithm": algo, "params": DS[algo][1]})
    return job, st, r


def get_job(job):
    st, j = call("GET", f"/v1/jobs/{job}")
    return j if st == 200 else None


def models_of(job):
    st, ms = call("GET", "/v1/models")
    return [m for m in (ms or []) if m.get("job_id") == job] if st == 200 else None


def wait_running(job, hold_s=8, limit=60):
    """Espera a RUNNING y deja pasar hold_s para que el runner esté de lleno entrenando."""
    t0 = time.time()
    while time.time() - t0 < limit:
        j = get_job(job)
        if j and j["status"] == "RUNNING" and j.get("worker"):
            time.sleep(hold_s)
            return int(j["worker"][1:])
        time.sleep(0.1)
    raise SystemExit("el job no llegó a RUNNING")


def wait_attempt(job, attempt, limit=60):
    """(epoch_ms host, job) en cuanto attempt >= N; sondeo cada 100 ms."""
    t0 = time.time()
    while time.time() - t0 < limit:
        j = get_job(job)
        if j and j["attempt"] >= attempt:
            return now_ms(), j
        time.sleep(0.1)
    return None, get_job(job)


def wait_terminal(job, limit=150):
    t0 = time.time()
    while time.time() - t0 < limit:
        j = get_job(job)
        if j and j["status"] in ("SUCCEEDED", "FAILED"):
            return j
        time.sleep(0.5)
    return get_job(job)


def kill_proc(node, proc):
    """kill -9 del proceso `proc` del nodo; devuelve el epoch_ms tomado DENTRO del contenedor."""
    r = sh("docker", "exec", CONT(node), "sh", "-c", f"date +%s%3N; kill -9 $(cat /run/storm/{proc}.pid)")
    if r.returncode:
        raise SystemExit(f"kill {proc}@n{node}: {r.stderr.strip()[:100]}")
    return int(r.stdout.split()[0])


def revive(node, proc):
    sh("docker", "exec", CONT(node), "touch", f"/run/storm/control/start-{proc}")


def alive_workers():
    st, ws = call("GET", "/v1/workers")
    return sorted(w["hostname"] for w in (ws or []) if w.get("status") == "ALIVE") if st == 200 else []


def wait_alive(n=5, limit=60):
    t0 = time.time()
    while time.time() - t0 < limit:
        if len(alive_workers()) >= n:
            return time.time() - t0
        time.sleep(0.5)
    return None


def incarnation(node):
    """Última incarnation con la que el agente del nodo se registró (de su log)."""
    inc, ts = None, None
    for line in logs(node).splitlines():
        if '"component":"worker"' in line and '"event":"registered"' in line:
            try:
                d = json.loads(line); inc, ts = d.get("incarnation"), d.get("ts")
            except ValueError:
                pass
    return inc, ts


def logs(node):
    r = sh("docker", "logs", CONT(node))
    return r.stdout + r.stderr


def worker_events(node, pat, since_ms):
    out = []
    for line in logs(node).splitlines():
        if '"component":"worker"' in line and any(p in line for p in pat):
            try:
                d = json.loads(line)
                t = datetime.fromisoformat(d["ts"].replace("Z", "+00:00")).timestamp() * 1000
                if t >= since_ms:
                    out.append((int(t - since_ms), d.get("event")))
            except (ValueError, KeyError):
                pass
    return out


def orphan_runners(node):
    r = sh("docker", "exec", CONT(node), "sh", "-c", "grep -la '[s]torm.worker.run' /proc/[0-9]*/cmdline 2>/dev/null | wc -l")
    return int(r.stdout.strip() or 0)


def meta_role(n):
    st, s = call("GET", "/v1/status", only=n)
    return (s or {}).get("role") if st == 200 else None


def leader():
    for n in NODES:
        if meta_role(n) == "leader":
            return n
    return None


def elections():
    c = 0
    for n in NODES:
        c += logs(n).count('"event":"became_leader"')
    return c


def stats(xs):
    xs = [x for x in xs if x is not None]
    if not xs:
        return "sin datos"
    return f"n={len(xs)} mediana={statistics.median(xs):.2f}s mín={min(xs):.2f} máx={max(xs):.2f}"


def save(name, data):
    os.makedirs("experiments/fase2/workers", exist_ok=True)
    p = f"experiments/fase2/workers/{name}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}.json"
    json.dump(data, open(p, "w"), indent=1, default=str)
    print(f"== datos crudos: {p}")


def finish(job):
    j = wait_terminal(job)
    ms = models_of(job)
    return j, (len(ms) if ms is not None else None)


# ---------------------------------------------------------------- escenarios

def p1(n):
    """F1 sobre un worker con un mlp en curso."""
    ds, rows = register_dataset("mlp"), []
    for i in range(n):
        job, st, _ = submit(ds, "mlp"); assert st == 201
        w = wait_running(job)
        tk = kill_proc(w, "worker")
        time.sleep(3)
        orph = orphan_runners(w)
        t2, j2 = wait_attempt(job, 2)
        revive(w, "worker")
        j, nm = finish(job)
        rows.append({"job": job, "worker1": f"n{w}", "kill_ms": tk, "kill_to_attempt2_s": None if t2 is None else (t2 - tk) / 1000,
                     "worker2": (j2 or {}).get("worker"), "final": (j or {}).get("status"), "attempt": (j or {}).get("attempt"),
                     "models": nm, "orphan_runners_at_3s": orph, "error_code": (j or {}).get("error_code")})
        wait_alive()
    print("== resumen P1 (pred: mediana 6,8 s, rango 6,0–7,6; attempt 2; 1 modelo)")
    print("   kill→attempt2:", stats([r["kill_to_attempt2_s"] for r in rows]))
    print("   final:", [(r["final"], r["attempt"], r["models"]) for r in rows], "huérfanos a +3 s:", [r["orphan_runners_at_3s"] for r in rows])
    save("p1", rows)


def p2(n):
    """F2: kill + start-worker (a los 2 s, antes de vencer el lease de 7 s)."""
    ds, rows = register_dataset("mlp"), []
    for i in range(n):
        job, _, _ = submit(ds, "mlp")
        w = wait_running(job)
        inc0, _ = incarnation(w)
        tk = kill_proc(w, "worker")
        time.sleep(2)
        revive(w, "worker")
        t2, j2 = wait_attempt(job, 2)
        time.sleep(3)
        inc1, ts1 = incarnation(w)
        j, nm = finish(job)
        reg = None
        if ts1:
            reg = datetime.fromisoformat(ts1.replace("Z", "+00:00")).timestamp() * 1000
        rows.append({"job": job, "worker1": f"n{w}", "inc_before": inc0, "inc_after": inc1,
                     "kill_to_register_s": None if reg is None else (reg - tk) / 1000,
                     "register_to_attempt2_s": None if (reg is None or t2 is None) else (t2 - reg) / 1000,
                     "final": (j or {}).get("status"), "attempt": (j or {}).get("attempt"), "models": nm})
        wait_alive()
    print("== resumen P2 (pred: incarnation +1; register→assign ≤ 0,6 s si reinicia antes del lease)")
    print("   incarnation:", [(r["inc_before"], r["inc_after"]) for r in rows])
    print("   register→attempt2:", stats([r["register_to_attempt2_s"] for r in rows]))
    print("   final:", [(r["final"], r["attempt"], r["models"]) for r in rows])
    save("p2", rows)


def p3(n):
    """F3: congelar el NODO del worker (docker pause) 12 s con un mlp en curso."""
    ds, rows = register_dataset("mlp"), []
    for i in range(n):
        job, _, _ = submit(ds, "mlp")
        w = wait_running(job)
        inc0, _ = incarnation(w)
        AVOID.add(w); a = now_ms(); sh("docker", "pause", CONT(w)); b = now_ms()
        t2, j2 = wait_attempt(job, 2, limit=40)
        time.sleep(max(0, 12 - (now_ms() - b) / 1000))
        c = now_ms(); sh("docker", "unpause", CONT(w)); AVOID.discard(w)
        time.sleep(10)
        inc1, _ = incarnation(w)
        ev = worker_events(w, ["runner_killed", "self_lease", "report_dropped", "registered"], c)
        j, nm = finish(job)
        rows.append({"job": job, "zombie": f"n{w}", "pause_ms_between": [a, b], "pause_to_attempt2_s": None if t2 is None else (t2 - b) / 1000,
                     "worker2": (j2 or {}).get("worker"), "inc_before": inc0, "inc_after": inc1, "events_after_unpause_ms": ev,
                     "final": (j or {}).get("status"), "attempt": (j or {}).get("attempt"), "models": nm})
        wait_alive()
    print("== resumen P3 (pred: va a otro worker; el zombi mata su runner ≤ 1 s tras descongelar; 0 modelos duplicados)")
    print("   pausa→attempt2:", stats([r["pause_to_attempt2_s"] for r in rows]))
    print("   incarnation zombi:", [(r["inc_before"], r["inc_after"]) for r in rows], "modelos:", [r["models"] for r in rows])
    print("   eventos del zombi tras descongelar:", [r["events_after_unpause_ms"][:3] for r in rows])
    save("p3", rows)


def p7(n):
    """Líder de meta + worker con el job, caídos a la vez."""
    ds, rows = register_dataset("mlp"), []
    for i in range(n):
        job, _, _ = submit(ds, "mlp")
        w = wait_running(job)
        ld = leader()
        res = {}
        ths = [threading.Thread(target=lambda: res.__setitem__("w", kill_proc(w, "worker"))),
               threading.Thread(target=lambda: res.__setitem__("m", kill_proc(ld, "meta")))]
        [t.start() for t in ths]; [t.join() for t in ths]
        first = min(res.values())
        t2, j2 = wait_attempt(job, 2, limit=60)
        revive(w, "worker"); revive(ld, "meta")
        j, nm = finish(job)
        rows.append({"job": job, "worker1": f"n{w}", "leader": f"n{ld}", "separation_s": abs(res["w"] - res["m"]) / 1000,
                     "kill_to_attempt2_s": None if t2 is None else (t2 - first) / 1000, "final": (j or {}).get("status"),
                     "attempt": (j or {}).get("attempt"), "models": nm})
        time.sleep(5); wait_alive()
    print("== resumen P7 (pred: attempt 2 a los 7,5–9 s; sin pérdidas ni duplicados)")
    print("   kill→attempt2:", stats([r["kill_to_attempt2_s"] for r in rows]))
    print("   separación kills:", [round(r["separation_s"], 3) for r in rows], "final:", [(r["final"], r["attempt"], r["models"]) for r in rows])
    save("p7", rows)


def p8(n):
    """Elección de meta (F1 sobre el líder) con workers sanos: 0 expire_worker, ningún job pierde su attempt."""
    ds, rows = register_dataset("mlp"), []
    for i in range(n):
        job, _, _ = submit(ds, "mlp")
        w = wait_running(job)
        ld = leader()
        e0 = elections()
        kill_proc(ld, "meta")
        time.sleep(15)
        j = get_job(job)
        alive = alive_workers()
        revive(ld, "meta")
        jf, nm = finish(job)
        rows.append({"job": job, "leader_killed": f"n{ld}", "elections_after": elections() - e0, "alive_at_15s": alive,
                     "attempt_at_15s": (j or {}).get("attempt"), "final": (jf or {}).get("status"),
                     "attempt_final": (jf or {}).get("attempt"), "models": nm})
        time.sleep(3)
    print("== resumen P8 (pred: 0 expire_worker en 15 s; el job conserva attempt 1)")
    for r in rows:
        print("  ", r["leader_killed"], "vivos:", len(r["alive_at_15s"]), "attempt@15s:", r["attempt_at_15s"], "final:", r["final"], r["attempt_final"], "modelos:", r["models"])
    save("p8", rows)


def f16(_n):
    """P4 (8 tfidf en ráfaga), P5 (30 jobs en <1 s), P6 (elecciones durante la carga)."""
    e0 = elections()
    ds = register_dataset("tfidf_logreg")
    t0 = time.time(); jobs = []
    for _ in range(8):
        job, st, _ = submit(ds, "tfidf_logreg"); jobs.append(job)
    seen = {}
    while time.time() - t0 < 150:
        done = 0
        for j in jobs:
            r = get_job(j)
            if r and r.get("worker"):
                seen.setdefault(j, r["worker"])
            done += bool(r and r["status"] in ("SUCCEEDED", "FAILED"))
        if done == len(jobs):
            break
        time.sleep(1)
    total = time.time() - t0
    dist = {}
    for w in seen.values():
        dist[w] = dist.get(w, 0) + 1
    fin = [get_job(j)["status"] for j in jobs]
    p4 = {"total_s": round(total, 1), "reparto": dist, "estados": fin}
    time.sleep(15)

    ds2 = register_dataset("linear_regression")
    acc, rej, codes = [], 0, {}
    lock = threading.Lock()

    def one():
        nonlocal rej
        job, st, r = submit(ds2, "linear_regression")
        with lock:
            if st == 201: acc.append(job)
            else:
                rej += 1; codes[(r or {}).get("error")] = codes.get((r or {}).get("error"), 0) + 1
    tb = time.time()
    ths = [threading.Thread(target=one) for _ in range(30)]
    [t.start() for t in ths]; [t.join() for t in ths]
    burst = time.time() - tb
    for j in acc:
        wait_terminal(j, 120)
    st_final = [get_job(j)["status"] for j in acc]
    p5 = {"aceptados": len(acc), "rechazados": rej, "codigos": codes, "rafaga_s": round(burst, 2),
          "estados": {s: st_final.count(s) for s in set(st_final)}}
    p6 = {"elecciones_durante": elections() - e0}
    print("== resumen F16")
    print("   P4 (pred: 5 workers distintos al inicio, reparto {2,2,2,1,1}, lote 58–75 s):", p4)
    print("   P5 (pred: 16–22 aceptados, el resto queue_full):", p5)
    print("   P6 (pred: 0 elecciones espontáneas):", p6)
    save("f16", {"p4": p4, "p5": p5, "p6": p6})


SCEN = {"p1": p1, "p2": p2, "p3": p3, "p7": p7, "p8": p8, "f16": f16}

if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in SCEN:
        sys.exit(f"uso: {sys.argv[0]} {'|'.join(SCEN)} [--n N]")
    n = int(sys.argv[sys.argv.index("--n") + 1]) if "--n" in sys.argv else 3
    r = sh("docker", "exec", CONT(1), "printenv", "STORM_TOKEN_CLIENT")
    TOK = r.stdout.strip()
    if not TOK:
        sys.exit("no pude leer STORM_TOKEN_CLIENT")
    if wait_alive() is None:
        sys.exit("no hay 5 workers ALIVE: ejecuta scripts/cluster_fresh.sh")
    SCEN[sys.argv[1]](n)
