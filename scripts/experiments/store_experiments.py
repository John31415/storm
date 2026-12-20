#!/usr/bin/env python3
"""Campaña del Bloque 4 (solo stdlib). Implementa R0..R7 de docs/EXPERIMENTOS_BLOQUE_4.md SIN modificarlas.

Uso:  python3 scripts/experiments/store_experiments.py <r0|r1|r2|r3|r4|r5|r6|r6b|r7> [--n N]
Requiere el clúster levantado (bash scripts/cluster_fresh.sh) con la imagen del Bloque 4.
Datos crudos en experiments/fase2/store/<escenario>-<UTC>.json; por consola solo bloques `== resumen`.

Instrumento (lecciones de los Bloques 2 y 3): el instante de un kill -9 de proceso se toma DENTRO del
contenedor; el de un `docker kill` de nodo se acota en el host (a antes, b después). «Reparado» se
mide en el registro público; «presente» en el inventario real de cada store.
"""
import json, os, sys, threading, time, uuid
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import worker_experiments as W  # reutiliza call/submit/finish/kill_proc/leader/logs...

NODES, CONT, sh, now_ms = W.NODES, W.CONT, W.sh, W.now_ms
RF = 3
SMALL = "auto-mpg/auto-mpg.csv"
OUT = "experiments/fase2/store"


def save(name, data):
    name = name + os.environ.get("STORM_EXP_TAG", "")  # p.ej. STORM_EXP_TAG=-post para la serie tras el parche 0012
    os.makedirs(OUT, exist_ok=True)
    p = f"{OUT}/{name}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}.json"
    json.dump(data, open(p, "w"), indent=1, default=str)
    print(f"== datos crudos: {p}")


def blobctl(via, *a, timeout=60):
    return sh("docker", "exec", CONT(via), "storm-blobctl", *a, timeout=timeout)


def live_via(dead=()):
    return next(n for n in NODES if n not in dead)


def seed(rel, via=1):
    ds, t0 = str(uuid.uuid4()), time.time()
    r = blobctl(via, "seed-dataset", "-id", ds, "-name", f"exp-{ds[:8]}", "-file", f"/seed/datasets/{rel}",
                "-format", rel.rsplit(".", 1)[1], "-path", rel, timeout=240)
    if r.returncode:
        raise SystemExit(f"seed {rel}: {(r.stdout + r.stderr)[-200:]}")
    return ds, time.time() - t0


def inventory(via, node, prefix):
    """Blobs que el store de `node` anuncia con ese prefijo, o None si no responde."""
    r = blobctl(via, "ls", f"n{node}", prefix, timeout=15)
    if r.returncode:
        return None
    try:
        return json.loads(r.stdout)["blobs"]
    except (ValueError, KeyError):
        return None


def holders(key, dead=()):
    via, have, unreach = live_via(dead), [], []
    for n in NODES:
        inv = inventory(via, n, key)
        if inv is None:
            unreach.append(f"n{n}")
        elif any(e["key"] == key for e in inv):
            have.append(f"n{n}")
    return have, unreach


def run_job(ds, algo="linear_regression"):
    job, st, r = W.submit(ds, algo)
    assert st == 201, (st, r)
    j, nm = W.finish(job)
    ms = W.models_of(job) or []
    return job, j, nm, (ms[0] if ms else None)


def submit_retry(ds, algo="linear_regression", limit=30):
    t0, last = time.time(), None
    while time.time() - t0 < limit:
        job, st, r = W.submit(ds, algo)
        if st == 201:
            return job, time.time() - t0
        last = (st, r)
        time.sleep(0.5)
    raise SystemExit(f"no pude enviar el job en {limit}s: {last}")


def read_ok(reader, key, cs):
    r = sh("docker", "exec", CONT(reader), "sh", "-c",
           f"rm -f /tmp/rd.bin; storm-blobctl get {key} {cs} /tmp/rd.bin && sha256sum /tmp/rd.bin | cut -d' ' -f1", timeout=60)
    return r.returncode == 0 and r.stdout.strip() == cs.split(":")[1]


class Sampler(threading.Thread):
    """Lee el artefacto cada ~0,5 s desde `reader` mientras dura el fallo."""

    def __init__(self, reader, key, cs):
        super().__init__(daemon=True)
        self.reader, self.key, self.cs, self.samples, self._stop_ev = reader, key, cs, [], threading.Event()

    def run(self):
        while not self._stop_ev.is_set():
            self.samples.append((now_ms(), read_ok(self.reader, self.key, self.cs)))
            time.sleep(0.5)

    def stop(self):
        self._stop_ev.set()
        self.join(timeout=70)

    def summary(self):
        return {"ok": sum(1 for _, o in self.samples if o), "total": len(self.samples)}


def replicas_of(job):
    ms = W.models_of(job)
    return ms[0]["artifact"]["replicas"] if ms else None


def wait_repaired(job, dead, limit=60):
    """(epoch_ms, réplicas) en cuanto el registro tiene 3 réplicas distintas y ninguna caída."""
    t0 = time.time()
    while time.time() - t0 < limit:
        reps = replicas_of(job)
        if reps and len(reps) == RF and not (set(reps) & dead):
            return now_ms(), reps
        time.sleep(0.2)
    return None, replicas_of(job)


def events(names, since_ms):
    """Eventos de meta (reparador) en los logs de todos los nodos desde since_ms: {evento: [(ms, peer, key, razón)]}."""
    out = {}
    for n in NODES:
        for line in W.logs(n).splitlines():
            if '"component":"meta"' not in line:
                continue
            for nm in names:
                if f'"event":"{nm}"' in line:
                    try:
                        d = json.loads(line)
                        t = datetime.fromisoformat(d["ts"].replace("Z", "+00:00")).timestamp() * 1000
                    except (ValueError, KeyError):
                        continue
                    if t >= since_ms:
                        out.setdefault(nm, []).append((int(t - since_ms), d.get("peer"), d.get("key"), d.get("reason")))
    return out


REPAIR_EV = ["store_unreachable", "store_reachable", "blob_repaired", "blob_pull_failed", "replicas_rejected",
             "repair_grace", "blob_unrecoverable"]


def registered_count():
    """Blobs registrados en meta (modelos + datasets): el trabajo pendiente del reparador si cae un store."""
    a, b = W.call("GET", "/v1/models"), W.call("GET", "/v1/datasets")
    return len(a[1] or []) + len(b[1] or [])


def put_or_die(r, what):
    if r.returncode:
        raise SystemExit(f"{what} falló (rc={r.returncode}): {(r.stdout + r.stderr)[-300:]}")
    return r


def kill_node(n):
    a = now_ms()
    sh("docker", "kill", CONT(n))
    b = now_ms()
    W.AVOID.add(n)
    return a, b


def start_node(n):
    sh("docker", "start", CONT(n))
    W.AVOID.discard(n)


def s(xs):
    return W.stats(xs)


# ---------------------------------------------------------------- escenarios

def r0(n):
    rows = []
    for _ in range(n):
        row = {}
        for rel in ("ag-news/ag-news-train.jsonl", "digit-recognizer/digit-recognizer-train.csv"):
            ds, sec = seed(rel)
            d = W.call("GET", f"/v1/datasets/{ds}")[1]
            key, cs = d["blob_key"], d["checksum"]
            hold, _ = holders(key)
            reader = next(x for x in NODES if f"n{x}" not in hold)
            t0 = time.time()
            ok = read_ok(reader, key, cs)
            row[rel] = {"seed_s": round(sec, 2), "size": d["size_bytes"], "registry": d.get("replicas"), "physical": hold,
                        "get_from_node_without_copy": f"n{reader}", "get_ok": ok, "get_s": round(time.time() - t0, 2)}
        ds, _ = seed(SMALL)
        job, j, nm, m = run_job(ds)
        a = m["artifact"]
        hold, _ = holders(a["key"])
        row["job"] = {"final": (j or {}).get("status"), "models": nm, "registry": a["replicas"], "physical": hold,
                      "read_from": {f"n{x}": read_ok(x, a["key"], a["checksum"]) for x in NODES}}
        rows.append(row)
    print("== resumen R0 (pred: 3 réplicas = físicas; 35 MB 1–8 s; 123 MB 2–20 s, falsa si ≥ 60 s; lectura desde nodo sin copia OK)")
    for r in rows:
        for rel in ("ag-news/ag-news-train.jsonl", "digit-recognizer/digit-recognizer-train.csv"):
            x = r[rel]
            print(f"   {rel.split('/')[0]}: siembra {x['seed_s']}s registro={x['registry']} físicas={x['physical']} get({x['get_from_node_without_copy']})={x['get_ok']} {x['get_s']}s")
        jb = r["job"]
        print(f"   job: {jb['final']} modelos={jb['models']} registro={jb['registry']} físicas={jb['physical']} lecturas_ok={sum(jb['read_from'].values())}/5")
    save("r0", rows)


def _one_artifact():
    ds, _ = seed(SMALL)
    job, j, nm, m = run_job(ds)
    assert m, f"el job no dejó modelo: {j}"
    a = m["artifact"]
    return ds, job, a["key"], a["checksum"], a["replicas"]


def r1(n):
    rows = []
    for it in range(n):
        ds, job, key, cs, reps = _one_artifact()
        backlog = registered_count()
        victim = int(reps[1][1:])
        reader = next(x for x in NODES if x != victim)
        smp = Sampler(reader, key, cs)
        smp.start()
        tk = W.kill_proc(victim, "store")
        reg_at_3s = None
        time.sleep(3)
        reg_at_3s = replicas_of(job)
        t_rep, reps2 = wait_repaired(job, {f"n{victim}"})
        time.sleep(1)
        smp.stop()
        hold, unr = holders(key, dead=(victim,))
        ev = events(["store_unreachable", "blob_repaired"], tk)
        W.revive(victim, "store")
        time.sleep(8)
        hold2, _ = holders(key)
        ev2 = events(["orphan_deleted", "store_reachable"], tk)
        rows.append({"iteration": it, "registered_blobs": backlog, "job": job, "victim": f"n{victim}", "reps_before": reps, "reg_at_3s": reg_at_3s, "reps_after": reps2,
                     "kill_to_repaired_s": None if t_rep is None else (t_rep - tk) / 1000, "physical_after_repair": hold,
                     "unreachable": unr, "reads": smp.summary(), "physical_after_revive": hold2,
                     "events_ms": {k: [e[0] for e in v] for k, v in {**ev, **ev2}.items()},
                     "orphan_deleted_for_key": [e for e in ev2.get("orphan_deleted", []) if e[2] == key]})
        W.wait_alive()
    print("== resumen R1 (pred: reparado 6,0–8,8 s mediana 7,2; registro intacto a +3 s; lecturas 100 %; excedente tras revivir, 0 borrados)")
    print("   kill→reparado:", s([r["kill_to_repaired_s"] for r in rows]))
    for r in rows:
        ok = set(r["physical_after_repair"]) == set(r["reps_after"] or [])
        print(f"   {r['victim']} registro@3s={r['reg_at_3s'] == r['reps_before']} →{r['reps_after']} físicas=registro:{ok} lecturas={r['reads']['ok']}/{r['reads']['total']} tras revivir físicas={len(r['physical_after_revive'])} borrados_clave={len(r['orphan_deleted_for_key'])}")
    save("r1", rows)


def _two_faults(n, mode):
    """mode: 'procs' (2 store), 'nodes' (2 nodos) o 'mixed' (1 nodo + el store de otro)."""
    rows = []
    for it in range(n):
        ds, job, key, cs, reps = _one_artifact()
        backlog = registered_count()
        hs = [int(x[1:]) for x in reps]
        ld = W.leader()
        killed_nodes, killed_store = [], []
        if mode == "procs":
            killed_store = hs[:2]
        elif mode == "nodes":
            killed_nodes = [ld, next(h for h in hs if h != ld)] if ld in hs else hs[:2]
        else:
            killed_nodes, killed_store = [hs[0]], [hs[1]]
        dead_nodes = set(killed_nodes) | set(killed_store)
        dead = {f"n{x}" for x in dead_nodes}
        live = sorted(f"n{x}" for x in NODES if x not in dead_nodes)
        reader = next(x for x in NODES if x not in dead_nodes)
        smp = Sampler(reader, key, cs)
        smp.start()
        res, ths = {}, []
        for v in killed_nodes:
            ths.append(threading.Thread(target=lambda v=v: res.__setitem__(f"node{v}", kill_node(v))))
        for v in killed_store:
            ths.append(threading.Thread(target=lambda v=v: res.__setitem__(f"store{v}", W.kill_proc(v, "store"))))
        [t.start() for t in ths]
        [t.join() for t in ths]
        starts = [v[0] if isinstance(v, tuple) else v for v in res.values()]
        ends = [v[1] if isinstance(v, tuple) else v for v in res.values()]
        t_a, t_b = min(starts), max(ends)
        job2, t_submit = submit_retry(ds)
        t_rep, reps2 = wait_repaired(job, dead, limit=90)
        j2, nm2 = W.finish(job2)
        ms2 = W.models_of(job2) or []
        reps_job2 = ms2[0]["artifact"]["replicas"] if ms2 else None
        smp.stop()
        ev = events(REPAIR_EV, t_a - 1000)
        for v in killed_nodes:
            start_node(v)
        for v in killed_store:
            W.revive(v, "store")
        W.wait_alive(5, 120)
        time.sleep(8)
        rows.append({"iteration": it, "registered_blobs": backlog, "events_ms_from_a_minus_1s": {k: [e[0] for e in v] for k, v in ev.items()},
                     "job": job, "mode": mode, "leader": f"n{ld}", "leader_killed": ld in killed_nodes, "killed_nodes": killed_nodes,
                     "killed_stores": killed_store, "reps_before": reps, "reps_after": reps2,
                     "from_a_s": None if t_rep is None else (t_rep - t_a) / 1000, "from_b_s": None if t_rep is None else (t_rep - t_b) / 1000,
                     "reads": smp.summary(), "job2_status": (j2 or {}).get("status"), "job2_models": nm2, "job2_submit_wait_s": round(t_submit, 1),
                     "job2_replicas": reps_job2, "live": live, "job2_on_exactly_live": sorted(reps_job2 or []) == live})
    pred = {"procs": "reparado 6,2–9,2 s (mediana 7,5)", "nodes": "6–12 s (con líder caído +0,5–2 s)", "mixed": "6–12 s"}[mode]
    print(f"== resumen {mode} (pred: {pred}; lecturas 100 %; job nuevo SUCCEEDED en exactamente los 3 nodos vivos)")
    print("   desde a (cota superior):", s([r["from_a_s"] for r in rows]), "| desde b (inferior):", s([r["from_b_s"] for r in rows]))
    for r in rows:
        print(f"   caídos nodos={r['killed_nodes']} stores={r['killed_stores']} líder_caído={r['leader_killed']} →{r['reps_after']} lecturas={r['reads']['ok']}/{r['reads']['total']} job2={r['job2_status']} réplicas={r['job2_replicas']} == vivos:{r['job2_on_exactly_live']} (envío esperó {r['job2_submit_wait_s']}s)")
    save({"procs": "r2", "nodes": "r3", "mixed": "r4"}[mode], rows)


def r2(n): _two_faults(n, "procs")
def r3(n): _two_faults(n, "nodes")
def r4(n): _two_faults(n, "mixed")


def r5(n):
    rows = []
    for _ in range(n):
        ds, job, key, cs, reps = _one_artifact()
        victim = int(reps[1][1:])
        tk = W.kill_proc(victim, "store")
        time.sleep(2)
        W.revive(victim, "store")
        t_back, t0 = None, time.time()
        while time.time() - t0 < 40:
            if inventory(live_via(), victim, key) is not None:
                t_back = now_ms()
                break
            time.sleep(0.3)
        time.sleep(14)
        reps_after = replicas_of(job)
        ev = events(["store_unreachable", "store_reachable", "blob_repaired"], tk)
        rows.append({"job": job, "victim": f"n{victim}", "reps_before": reps, "reps_after": reps_after,
                     "back_after_kill_s": None if t_back is None else (t_back - tk) / 1000,
                     "events": {k: len(v) for k, v in ev.items()}})
        W.wait_alive()
    print("== resumen R5 (pred: 0 blob_repaired; registro intacto; store de vuelta ≤ 6 s; control: ≥1 unreachable y ≥1 reachable)")
    print("   vuelta del store:", s([r["back_after_kill_s"] for r in rows]))
    for r in rows:
        print(f"   {r['victim']} registro intacto={r['reps_before'] == r['reps_after']} eventos={r['events']}")
    save("r5", rows)


def r6(n):
    rows = []
    for _ in range(n):
        fake = str(uuid.uuid4())
        key = f"models/{fake}/1/m"
        before, _ = holders(key)
        r = sh("docker", "exec", CONT(1), "sh", "-c", f"head -c 4096 /dev/urandom > /tmp/orph.bin && storm-blobctl put {key} /tmp/orph.bin", timeout=60)
        put_or_die(r, "put del huérfano")
        t_put = now_ms()
        art = json.loads(r.stdout)
        after, _ = holders(key)
        first = int(art["replicas"][0][1:])
        t_gone = None
        while now_ms() - t_put < 120_000:
            inv = inventory(live_via(), first, key)
            if inv is not None and not any(e["key"] == key for e in inv):
                t_gone = now_ms()
                break
            time.sleep(0.5)
        final, _ = holders(key)
        ev = events(["orphan_deleted"], t_put - 5000)
        mine = [e for e in ev.get("orphan_deleted", []) if e[2] == key]
        rows.append({"key": key, "before": before, "after_put": after, "final": final,
                     "put_to_gone_s": None if t_gone is None else (t_gone - t_put) / 1000, "deleted_events": len(mine),
                     "reasons": sorted({e[3] for e in mine})})
    print("== resumen R6 (pred: 0→3→0 copias; desaparece a los 30,0–32,6 s; 3 eventos orphan_deleted razón job_unknown)")
    print("   put→desaparece:", s([r["put_to_gone_s"] for r in rows]))
    for r in rows:
        print(f"   copias {len(r['before'])}→{len(r['after_put'])}→{len(r['final'])} eventos={r['deleted_events']} razones={r['reasons']}")
    save("r6", rows)


def r6b(n):
    rows = []
    for _ in range(n):
        ds, _ = seed("digit-recognizer/digit-recognizer-train.csv")
        job, st, _ = W.submit(ds, "mlp")
        W.wait_running(job, hold_s=1)
        key = f"models/{job}/1/zzz"
        r = sh("docker", "exec", CONT(1), "sh", "-c", f"head -c 2048 /dev/urandom > /tmp/zzz.bin && storm-blobctl put {key} /tmp/zzz.bin", timeout=60)
        put_or_die(r, "put de zzz")
        time.sleep(38)
        j = W.get_job(job)
        status_at_38 = (j or {}).get("status")
        present_at_38, _ = holders(key)
        jf = W.wait_terminal(job, 240)
        t_term, t_gone = now_ms(), None
        while now_ms() - t_term < 60_000:
            inv = inventory(live_via(), int(json.loads(r.stdout)["replicas"][0][1:]), key)
            if inv is not None and not any(e["key"] == key for e in inv):
                t_gone = now_ms()
                break
            time.sleep(0.5)
        ev = events(["orphan_deleted"], t_term - 120_000)
        rows.append({"job": job, "status_at_38s": status_at_38, "present_at_38s": present_at_38, "final": (jf or {}).get("status"),
                     "terminal_to_gone_s": None if t_gone is None else (t_gone - t_term) / 1000,
                     "reasons": sorted({e[3] for e in ev.get("orphan_deleted", []) if e[2] == key})})
    print("== resumen R6b (pred: se conserva mientras RUNNING a los 38 s; tras SUCCEEDED se borra ≤ 3 s, razón job_terminal)")
    for r in rows:
        evaluable = r["status_at_38s"] == "RUNNING"
        print(f"   estado a 38 s={r['status_at_38s']} presente={r['present_at_38s']} ({'evaluable' if evaluable else 'NO EVALUABLE: el job ya había terminado'}) final={r['final']} terminal→borrado={r['terminal_to_gone_s']}s razones={r['reasons']}")
    save("r6b", rows)


def r7(n):
    rows = []
    for _ in range(n):
        ds, job, key, cs, reps = _one_artifact()
        victim = int(reps[0][1:])
        dd = sh("docker", "exec", CONT(victim), "printenv", "STORM_DATA_DIR").stdout.strip() or "/data"
        path = f"{dd}/store/blobs/{key}"
        sh("docker", "exec", CONT(victim), "python3", "-c",
           f"f=open('{path}','r+b'); f.seek(-1,2); b=f.read(1); f.seek(-1,2); f.write(bytes([b[0]^255])); f.close()")
        t_read = now_ms()
        ok = read_ok(victim, key, cs)  # lee con Self=victim: su propio store da 500 blob_corrupt y se pasa a otra réplica
        t_back, t0 = None, time.time()
        while time.time() - t0 < 40:
            inv = inventory(live_via(), victim, key)
            if inv and any(e["key"] == key and e["checksum"] == cs for e in inv):
                t_back = now_ms()
                break
            time.sleep(0.3)
        ls = sh("docker", "exec", CONT(victim), "sh", "-c", f"ls -a {os.path.dirname(path)}").stdout.split()
        rows.append({"job": job, "victim": f"n{victim}", "read_ok": ok, "corrupt_files": [x for x in ls if x.startswith(".corrupt-")],
                     "read_to_present_s": None if t_back is None else (t_back - t_read) / 1000, "reps": replicas_of(job)})
        W.wait_alive()
    print("== resumen R7 (pred: lectura OK; .corrupt-* presente; el store recupera el blob ≤ 4,5 s)")
    print("   lectura→presente de nuevo:", s([r["read_to_present_s"] for r in rows]))
    for r in rows:
        print(f"   {r['victim']} lectura_ok={r['read_ok']} apartados={len(r['corrupt_files'])} registro={r['reps']}")
    save("r7", rows)


def r7b(n):
    """R7 con el observable correcto (post-hoc): el registro vuelve a 3 réplicas y TODAS están físicamente
    íntegras (el reparador puede elegir otro nodo que la víctima)."""
    rows = []
    for _ in range(n):
        ds, job, key, cs, reps = _one_artifact()
        victim = int(reps[0][1:])
        dd = sh("docker", "exec", CONT(victim), "printenv", "STORM_DATA_DIR").stdout.strip() or "/data"
        path = f"{dd}/store/blobs/{key}"
        sh("docker", "exec", CONT(victim), "python3", "-c",
           f"f=open('{path}','r+b'); f.seek(-1,2); b=f.read(1); f.seek(-1,2); f.write(bytes([b[0]^255])); f.close()")
        t_read = now_ms()
        ok = read_ok(victim, key, cs)
        t_ok, regs, hold, t0 = None, None, None, time.time()
        while time.time() - t0 < 60:
            regs = replicas_of(job)
            hold, _ = holders(key)
            if regs and len(regs) == RF and set(hold) == set(regs):
                t_ok = now_ms()
                break
        rows.append({"job": job, "victim": f"n{victim}", "read_ok": ok, "healthy_after_s": None if t_ok is None else (t_ok - t_read) / 1000,
                     "registry": regs, "physical": hold, "victim_in_registry": f"n{victim}" in (regs or [])})
        W.wait_alive()
    print("== resumen R7b (post-hoc; pred: registro de 3 réplicas = copias físicas íntegras ≤ 4,5 s tras la lectura; resolución ≈ 1,5 s)")
    print("   lectura→sano:", s([r["healthy_after_s"] for r in rows]))
    for r in rows:
        print(f"   {r['victim']} lectura_ok={r['read_ok']} registro={r['registry']} físicas={r['physical']} víctima_en_registro={r['victim_in_registry']}")
    save("r7b", rows)


SCEN = {"r0": r0, "r1": r1, "r2": r2, "r3": r3, "r4": r4, "r5": r5, "r6": r6, "r6b": r6b, "r7": r7, "r7b": r7b}

if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in SCEN:
        sys.exit(f"uso: {sys.argv[0]} {'|'.join(SCEN)} [--n N]")
    n = int(sys.argv[sys.argv.index("--n") + 1]) if "--n" in sys.argv else 3
    r = sh("docker", "exec", CONT(1), "printenv", "STORM_TOKEN_CLIENT")
    W.TOK = r.stdout.strip()
    if not W.TOK:
        sys.exit("no pude leer STORM_TOKEN_CLIENT")
    if W.wait_alive() is None:
        sys.exit("no hay 5 workers ALIVE: ejecuta scripts/cluster_fresh.sh")
    SCEN[sys.argv[1]](n)
