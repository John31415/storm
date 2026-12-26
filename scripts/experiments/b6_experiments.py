#!/usr/bin/env python3
"""Campaña del Bloque 6 (docs/EXPERIMENTOS_BLOQUE_6.md). Solo stdlib.

Uso:  python3 scripts/experiments/b6_experiments.py c6
      python3 scripts/experiments/b6_experiments.py calib [--hidden 256] [--iter 30]
      python3 scripts/experiments/b6_experiments.py bh | n1 | n2 | n3 | s1 | s2  (clúster limpio; 3 veces cada uno)
`c6` se ejecuta primero: si falla, no se mide nada más. `calib` no juzga predicciones: busca
los parámetros de un «job largo» (>= 30 s).
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import api_lib as L  # noqa: E402
from b6_pred import PRED  # noqa: E402

OUT = Path("experiments/fase2/particion")
LONG_DATASET = "digit-recognizer/digit-recognizer-train.csv"  # nunca «el primer csv»
VERDICTS: list[dict] = []


def judge(pid: str, value: float | None, note: str = "") -> str:
    lo, hi, desc = PRED[pid]
    verdict = "NO EVALUABLE" if value is None else ("OK" if lo <= value <= hi else "FUERA")
    VERDICTS.append({"id": pid, "pred": [lo, hi], "obs": value, "verdict": verdict, "note": note})
    print(f"  {verdict:<12} {pid:<6} pred=[{lo}, {hi}] obs={value}  ({desc}) {note}")
    return verdict


def save(name: str, data: dict) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    path = OUT / f"{name}-{time.strftime('%Y%m%dT%H%M%S')}.json"
    path.write_text(json.dumps({"verdicts": VERDICTS, "data": data}, indent=1, default=str))
    print(f"  guardado: {path}")


# --- alcanzabilidad -------------------------------------------------------------------------

PROBE = """
import json, socket
out = {}
for n in range(1, 6):
    try:
        socket.create_connection((f"n{n}", 7001), timeout=1).close()
        out[n] = True
    except OSError:
        out[n] = False
print(json.dumps(out))
"""


def reach_from(node: int) -> dict[int, bool]:
    """Qué `meta` alcanza `node`, visto desde DENTRO de su contenedor."""
    r = L.sh("docker", "exec", L.CONT(node), "python", "-c", PROBE, timeout=30)
    if r.returncode:
        raise RuntimeError(f"sonda en n{node} falló: {r.stderr.strip()}")
    return {int(k): v for k, v in json.loads(r.stdout).items()}


def matches_groups(matrix: dict[int, dict[int, bool]], groups: list[set[int]]) -> bool:
    """Cada nodo sondeado alcanza exactamente los nodos de su grupo, ni más ni menos."""
    if not matrix:
        return False  # sin sondas no hay evidencia
    for src, seen in matrix.items():
        group = next(g for g in groups if src in g)
        if {dst for dst, ok in seen.items() if ok} != group:
            return False
    return True


# --- partición -------------------------------------------------------------------------------


def partition(a: set[int], b: set[int]) -> tuple[int, int]:
    """Aplica F6. Devuelve (antes, después) en epoch ms del host: el corte no es instantáneo."""
    spec = [",".join(f"n{n}" for n in sorted(g)) for g in (a, b)]
    before = L.now_ms()
    r = L.sh("bash", "scripts/faults/f6_partition.sh", *spec, timeout=120)
    if r.returncode:
        raise RuntimeError(f"f6 falló: {r.stderr.strip() or r.stdout.strip()}")
    return before, L.now_ms()


def heal() -> None:
    r = L.sh("bash", "scripts/faults/f7_heal.sh", timeout=120)
    if r.returncode:
        raise RuntimeError(f"f7 falló: {r.stderr.strip() or r.stdout.strip()}")


# --- logs ------------------------------------------------------------------------------------


def parse_log_lines(text: str) -> list[dict]:
    """Líneas JSON de `docker logs` -> eventos {ms, name, ...}. Ignora lo que no sea un evento."""
    out = []
    for line in text.splitlines():
        try:
            d = json.loads(line)
            ms = L.parse_iso_ms(d.get("ts") or d.get("time"))
        except (ValueError, TypeError, AttributeError):
            continue
        name = d.get("event") or d.get("msg")
        if ms is not None and name:
            out.append({**d, "ms": ms, "name": name})
    return out


def events(since_ms: int) -> list[dict]:
    """Eventos de los 5 nodos desde `since_ms`, ordenados; `ctr` = nodo que los escribió."""
    out = []
    for n in L.NODES:
        r = L.sh("docker", "logs", "--since", str(since_ms // 1000 - 1), L.CONT(n), timeout=60)
        out += [{**e, "ctr": n} for e in parse_log_lines(r.stdout + "\n" + r.stderr)
                if e["ms"] >= since_ms]
    return sorted(out, key=lambda e: e["ms"])


def first(evs: list[dict], name: str, **match: Any) -> dict | None:
    return next((e for e in evs
                 if e["name"] == name and all(e.get(k) == v for k, v in match.items())), None)


def leaderless_gap_ms(evs: list[dict]) -> int | None:
    """Desde que un líder pasa a seguidor hasta el siguiente `became_leader`. 0 si nadie fue
    depuesto; None si fue depuesto y no apareció sucesor."""
    down = next((e for e in evs if e["name"] == "became_follower"
                 and str(e.get("from", "")).lower() == "leader"), None)
    if down is None:
        return 0
    up = next((e for e in evs if e["name"] == "became_leader" and e["ms"] >= down["ms"]), None)
    return None if up is None else up["ms"] - down["ms"]


def caught_up(target: int, statuses: list[dict | None]) -> bool:
    """Las 5 réplicas responden y han aplicado al menos `target`."""
    return len(statuses) == 5 and all(st and st.get("last_applied", -1) >= target for st in statuses)


def check_log_instrument() -> None:
    """Control positivo: si el parser no ve ni una elección desde el arranque, no sirve."""
    if first(events(1000), "became_leader") is None:
        sample = L.sh("docker", "logs", "--tail", "3", L.CONT(1))
        raise SystemExit(f"el parser no ve `became_leader`; muestra: {sample.stdout}{sample.stderr}")


# --- carga -----------------------------------------------------------------------------------


def open_loop(fn, rate: float, seconds: float) -> tuple[list, list[threading.Thread]]:
    """Lanza `fn(i)` a ritmo fijo SIN esperar a la anterior (si no, un servidor lento frenaría
    la carga y ocultaría la cola). Devuelve (resultados, hilos): hay que hacer join."""
    results: list = []
    threads: list[threading.Thread] = []
    start = time.monotonic()
    for i in range(int(rate * seconds)):
        time.sleep(max(0.0, start + i / rate - time.monotonic()))
        t = threading.Thread(target=lambda i=i: results.append(fn(i)), daemon=True)
        t.start()
        threads.append(t)
    return results, threads


def join_all(threads: list[threading.Thread], timeout: float = 120) -> None:
    end = time.monotonic() + timeout
    for t in threads:
        t.join(max(0.0, end - time.monotonic()))


def meta_attempts(text: str, path_prefix: str) -> list[int]:
    """`attempts` de los avisos `meta_unavailable` del api (no llevan `ts`: los escribe Python)."""
    out = []
    for line in text.splitlines():
        start = line.find("{")
        try:
            d = json.loads(line[start:]) if start >= 0 else None
        except ValueError:
            continue
        if (isinstance(d, dict) and d.get("event") == "meta_unavailable"
                and str(d.get("path", "")).startswith(path_prefix)):
            out.append(d["attempts"])
    return out


def minority_orphans(evs: list[dict], registered: set[str]) -> list[dict]:
    """`orphan_deleted` de claves que están registradas: borraría datos vivos (P5)."""
    return [e for e in evs if e["name"] == "orphan_deleted" and e.get("key") in registered]


def majority_disruptions(evs: list[dict], majority: set[int]) -> int:
    """Workers de la mayoría que se autoexpiraron: una partición limpia no debe tocarlos."""
    return sum(e["name"] == "self_lease_expired" and e.get("ctr") in majority for e in evs)


def replicas_in(records: list[dict], nodes: set[int]) -> int:
    """Cuántos registros (modelos o datasets) listan algún nodo de `nodes`."""
    names = {f"n{n}" for n in nodes}
    return sum(1 for r in records
               if names & set((r.get("artifact") or r).get("replicas") or []))


# --- preparación -----------------------------------------------------------------------------


def ready() -> str:
    token = L.env_token()
    if L.wait_ready(token) is None:
        raise SystemExit("el clúster no está listo")
    check_log_instrument()
    return token


def place_leader(token: str, node: int | None = None, avoid: int | None = None) -> int:
    """Mata y revive el `meta` líder hasta que el líder cumple lo pedido."""
    for _ in range(40):
        lead = L.leader(token)
        if lead is not None and (node is None or lead == node) and lead != avoid:
            return lead
        if lead is not None:
            L.kill_proc(lead, "meta")
            time.sleep(2)
            L.start_proc(lead, "meta")
        if L.wait_ready(token) is None:
            raise SystemExit("el clúster no se recuperó al mover el líder")
    raise SystemExit("no conseguí colocar el líder en 40 intentos")


def submit(fo: L.Failover, body: dict) -> str:
    op = fo.call("POST", "/jobs", body, {"Idempotency-Key": uuid.uuid4().hex})
    if not op.ok:
        raise SystemExit(f"POST /jobs falló: {op.status} {op.resp.body if op.resp else ''}")
    return op.resp.body["id"]


def register(fo: L.Failover, path: str) -> str:
    op = fo.call("POST", "/datasets", {"name": f"exp6-{uuid.uuid4().hex[:8]}", "path": path})
    if not op.ok:
        raise SystemExit(f"registro falló: {op.status} {op.resp.body if op.resp else ''}")
    return op.resp.body["id"]


def get_job(fo: L.Failover, jid: str) -> dict | None:
    op = fo.call("GET", f"/jobs/{jid}")
    return op.resp.body if op.ok else None


def wait_status(fo: L.Failover, jid: str, states: tuple, timeout: float) -> dict | None:
    t0, job = time.monotonic(), None
    while time.monotonic() - t0 < timeout:
        job = get_job(fo, jid) or job
        if job and job["status"] in states:
            break
        time.sleep(1)
    return job


# --- escenarios -----------------------------------------------------------------------------


def s_bh(args: argparse.Namespace) -> None:
    os.environ["STORM_NETEM_MODE"] = "image"  # `host` pediría sudo dentro de un subproceso
    if L.sh("docker", "image", "inspect", "storm-netem").returncode:
        r = L.sh("docker", "build", "-q", "-t", "storm-netem", "-f", "scripts/faults/Dockerfile.netem",
                 "scripts/faults", timeout=280)  # antes del fallo: no debe contar entre a y b
        if r.returncode:
            raise SystemExit(f"no se pudo construir storm-netem: {r.stderr}")
    token = ready()
    place_leader(token, avoid=1)
    fo = L.Failover(start=2, per_try=180, overall=200, failover_503=True)
    ds = register(fo, LONG_DATASET)
    jid = submit(fo, {"dataset_id": ds, "algorithm": "mlp", "target": "label",
                      "params": {"hidden_layer_size": args.hidden, "max_iter": args.iter}})
    job = wait_status(fo, jid, ("RUNNING", "SUCCEEDED", "FAILED"), 90)
    if not job or job["status"] != "RUNNING" or job.get("worker") != "n1":
        raise SystemExit(f"precondición: el job debe estar RUNNING en n1: {job}")
    time.sleep(5)
    data: dict[str, Any] = {"job": jid, "leader": L.leader(token)}
    try:
        a = L.now_ms()
        r = L.sh("bash", "scripts/faults/f4_loss.sh", "n1", "100", timeout=120)
        b = L.now_ms()
        if r.returncode:
            raise RuntimeError(f"f4 falló: {r.stderr.strip() or r.stdout.strip()}")
        probe = ("import socket,time\nt=time.monotonic()\n"
                 "try:\n socket.create_connection(('n1',7003),timeout=2)\n"
                 "except OSError:\n pass\nprint((time.monotonic()-t)*1000)")
        hang = L.sh("docker", "exec", L.CONT(2), "python", "-c", probe, timeout=30)
        judge("BH.0", round(float(hang.stdout)) if not hang.returncode else None)
        time.sleep(25)
        data.update(a=a, b=b)
    finally:
        heal()
    evs = events(a)
    expired = first(evs, "self_lease_expired", ctr=1)
    assigned = first(evs, "job_assigned", job_id=jid, attempt=2)
    judge("BH.1", (expired["ms"] - a) / 1000 if expired else None)
    judge("BH.2", (expired["ms"] - b) / 1000 if expired else None)
    judge("BH.3", (assigned["ms"] - expired["ms"]) / 1000 if expired and assigned else None,
          "" if expired and assigned else f"expired={bool(expired)} assigned={bool(assigned)}")
    job = wait_status(fo, jid, ("SUCCEEDED", "FAILED"), 300)
    models = fo.call("GET", "/models")
    mine = [m for m in models.resp.body if m["job_id"] == jid] if models.ok else []
    judge("BH.4", int(bool(job) and job["status"] == "SUCCEEDED" and len(mine) == 1),
          f"status={job and job['status']} attempt={job and job.get('attempt')} modelos={len(mine)}")
    data.update(events=[e for e in evs if e["name"] in
                        ("self_lease_expired", "runner_killed", "job_assigned", "became_leader")],
                final=job)
    save("bh", data)


def s_n2(args: argparse.Namespace) -> None:
    token = ready()
    place_leader(token, node=1)
    minority, majority = {1, 2}, {3, 4, 5}
    maj = L.Failover(nodes=[3, 4, 5], start=3)
    ds = register(maj, "auto-mpg/auto-mpg.csv")
    job_body = {"dataset_id": ds, "algorithm": "linear_regression", "target": "mpg"}
    ops: list[L.Op] = []
    stop = threading.Event()

    def load() -> None:
        i = 0
        while not stop.is_set():
            if i % 4 == 0:
                ops.append(maj.call("POST", "/jobs", job_body, {"Idempotency-Key": uuid.uuid4().hex}))
            else:
                ops.append(maj.call("GET", "/jobs"))
            i += 1
            stop.wait(0.5)

    term0 = (L.meta_status(2, token) or {}).get("term")
    thread = threading.Thread(target=load, daemon=True)
    thread.start()
    min_jobs: list[str] = []
    min_names: list[str] = []
    try:
        time.sleep(3)
        a, b = partition(minority, majority)
        while L.now_ms() - b < 45_000:
            key, name = uuid.uuid4().hex, f"exp6-min-{uuid.uuid4().hex[:8]}"
            min_jobs.append(L.expected_job_id(key))
            min_names.append(name)
            L.request("POST", L.api_url(1) + "/jobs", job_body, {"Idempotency-Key": key}, timeout=15)
            L.request("POST", L.api_url(2) + "/datasets",
                      {"name": name, "path": "auto-mpg/auto-mpg.csv"}, timeout=45)
        term1 = (L.meta_status(2, token) or {}).get("term")
        th = L.now_ms()
    finally:
        heal()
    healed = L.now_ms()

    target, t_conv, t_alive = None, None, None
    while L.now_ms() - healed < 40_000 and (t_conv is None or t_alive is None
                                           or L.now_ms() - healed < 11_000):
        statuses = [L.meta_status(n, token) for n in L.NODES]
        if t_conv is None and target is not None and caught_up(target, statuses):
            t_conv = (L.now_ms() - healed) / 1000
        target = max((st["commit_index"] for st in statuses if st), default=None)
        if t_alive is None:
            w = L.request("GET", L.api_url(3) + "/workers", timeout=8)
            if w.status == 200 and sum(x["status"] == "ALIVE" for x in w.body) == 5:
                t_alive = (L.now_ms() - healed) / 1000
        time.sleep(0.5)
    stop.set()
    thread.join(timeout=30)

    during = [o for o in ops if o.t0 >= a and o.t1 <= th]
    after = [o for o in ops if o.t1 >= th and o.t0 <= healed + 10_000]
    evs = events(a)
    new = next((e for e in evs if e["name"] == "became_leader" and e["ctr"] in majority), None)
    judge("N2.1", sum(not o.ok for o in during) if during else None, f"de {len(during)} ops")
    judge("N2.2", round(max(o.ms for o in during)) if during else None)
    judge("N2.3", (new["ms"] - b) / 1000 if new else None,
          f"desde el INICIO del corte: {(new['ms'] - a) / 1000 if new else None} s")
    jobs = maj.call("GET", "/jobs")
    sets = maj.call("GET", "/datasets")
    present = None
    if jobs.ok and sets.ok:
        present = (len({j["id"] for j in jobs.resp.body} & set(min_jobs))
                   + len({d["name"] for d in sets.resp.body} & set(min_names)))
    judge("N2.4", present, f"intentadas: {len(min_jobs)} jobs, {len(min_names)} datasets")
    judge("H.1", t_conv)
    judge("H.2", t_alive)
    judge("H.3", sum(not o.ok for o in after) if after else None, f"de {len(after)} ops")
    judge("H.4", round(max(o.ms for o in after)) if after else None)
    judge("H.5", term1 - term0 if term0 is not None and term1 is not None else None)
    judge("H.6", leaderless_gap_ms([e for e in evs if e["ms"] >= th]))
    save("n2", {"cut": [a, b], "heal": [th, healed], "latency_during": L.summarize([o.ms for o in during]),
                "events": [e for e in evs if e["name"] in
                           ("became_leader", "became_follower", "check_quorum_stepdown")]})


def s_c6(args: argparse.Namespace) -> None:
    token = L.env_token()
    if L.wait_ready(token) is None:
        raise SystemExit("el clúster no está listo")
    minority, majority = {1, 2}, {3, 4, 5}
    everyone = set(L.NODES)
    control = {n: reach_from(n) for n in L.NODES}
    if not matches_groups(control, [everyone]):
        raise SystemExit(f"sin fallo ya hay nodos inalcanzables: {control}")
    data: dict[str, Any] = {"before": control}
    try:
        data["cut_ms"] = partition(minority, majority)
        during = {n: reach_from(n) for n in L.NODES}
        ports = {n: L.request("GET", L.api_url(n) + "/healthz", timeout=3).status for n in L.NODES}
        data.update(during=during, ports=ports)
        judge("C6.1", int(matches_groups(during, [minority, majority])))
        judge("C6.2", int(all(s == 200 for s in ports.values())), f"{ports}")
        time.sleep(20)
    finally:
        heal()
    after = {n: reach_from(n) for n in L.NODES}
    data["after"] = after
    judge("C6.3", int(matches_groups(after, [everyone])))
    save("c6", data)


def s_calib(args: argparse.Namespace) -> None:
    fo = L.Failover(start=1, per_try=180, overall=200)
    op = fo.call("POST", "/datasets", {"name": f"cal-{uuid.uuid4().hex[:8]}", "path": LONG_DATASET})
    if not op.ok:
        raise SystemExit(f"registro falló: {op.status} {op.resp.body if op.resp else ''}")
    params = {"hidden_layer_size": args.hidden, "max_iter": args.iter}
    body = {"dataset_id": op.resp.body["id"], "algorithm": "mlp", "target": "label", "params": params}
    op = fo.call("POST", "/jobs", body, {"Idempotency-Key": uuid.uuid4().hex})
    if not op.ok:
        raise SystemExit(f"POST /jobs falló: {op.status} {op.resp.body if op.resp else ''}")
    jid, t0, job = op.resp.body["id"], time.monotonic(), op.resp.body
    while job["status"] not in ("SUCCEEDED", "FAILED"):
        if time.monotonic() - t0 > 900:
            raise SystemExit(f"más de 900 s sin terminar: {jid}")
        time.sleep(2)
        got = fo.call("GET", f"/jobs/{jid}")
        job = got.resp.body if got.ok else job
    start, end = L.parse_iso_ms(job.get("started_at")), L.parse_iso_ms(job.get("finished_at"))
    secs = (end - start) / 1000 if start and end else None
    print(f"  {job['status']} worker={job.get('worker')} attempt={job.get('attempt')} "
          f"duración={secs} s params={params} error={job.get('error')}")


# --- piezas comunes de N1 y N3 ---------------------------------------------------------------


class Load:
    """Cliente de la mayoría: `GET /jobs` cada 0,5 s y un `POST /jobs` cada `post_every` ops."""

    def __init__(self, nodes: set[int], body: dict, post_every: int = 8) -> None:
        self.fo = L.Failover(nodes=sorted(nodes), start=min(nodes))
        self.ops: list = []
        self._body, self._every = body, post_every
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        i = 0
        while not self._stop.is_set():
            if i % self._every == 0:
                key = {"Idempotency-Key": uuid.uuid4().hex}
                self.ops.append(self.fo.call("POST", "/jobs", self._body, key))
            else:
                self.ops.append(self.fo.call("GET", "/jobs"))
            i += 1
            self._stop.wait(0.5)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=30)


def heal_rows(token: str, via: int, a: int, th: int, healed: int, load: Load) -> list[dict]:
    """Filas H.1-H.4 y H.6 (las mismas definiciones que en N2). Para la carga al terminar."""
    target, t_conv, t_alive = None, None, None
    while L.now_ms() - healed < 40_000 and (t_conv is None or t_alive is None
                                            or L.now_ms() - healed < 11_000):
        statuses = [L.meta_status(n, token) for n in L.NODES]
        if t_conv is None and target is not None and caught_up(target, statuses):
            t_conv = (L.now_ms() - healed) / 1000
        target = max((st["commit_index"] for st in statuses if st), default=None)
        if t_alive is None:
            w = L.request("GET", L.api_url(via) + "/workers", timeout=8)
            if w.status == 200 and sum(x["status"] == "ALIVE" for x in w.body) == 5:
                t_alive = (L.now_ms() - healed) / 1000
        time.sleep(0.5)
    load.stop()
    after = [o for o in load.ops if o.t1 >= th and o.t0 <= healed + 10_000]
    evs = events(a)
    judge("H.1", t_conv)
    judge("H.2", t_alive)
    judge("H.3", sum(not o.ok for o in after) if after else None, f"de {len(after)} ops")
    judge("H.4", round(max(o.ms for o in after)) if after else None)
    judge("H.6", leaderless_gap_ms([e for e in evs if e["ms"] >= th]))
    return evs


def long_job(fo: L.Failover, args: argparse.Namespace) -> str:
    """Job largo que debe quedar RUNNING en n1 (con el clúster ocioso gana el desempate)."""
    ds = register(fo, LONG_DATASET)
    jid = submit(fo, {"dataset_id": ds, "algorithm": "mlp", "target": "label",
                      "params": {"hidden_layer_size": args.hidden, "max_iter": args.iter}})
    job = wait_status(fo, jid, ("RUNNING", "SUCCEEDED", "FAILED"), 90)
    if not job or job["status"] != "RUNNING" or job.get("worker") != "n1":
        raise SystemExit(f"precondición: el job debe estar RUNNING en n1: {job}")
    return jid


def job_story(evs: list[dict], jid: str) -> list[dict]:
    """Todo lo que los logs dicen de un job, con todos sus campos (para saber POR QUÉ falló)."""
    return [e for e in evs if e.get("job_id") == jid]


def one_model(fo: L.Failover, pid: str, jid: str) -> dict | None:
    job = wait_status(fo, jid, ("SUCCEEDED", "FAILED"), 300)
    models = fo.call("GET", "/models")
    mine = [m for m in models.resp.body if m["job_id"] == jid] if models.ok else []
    judge(pid, int(bool(job) and job["status"] == "SUCCEEDED" and len(mine) == 1),
          f"status={job and job['status']} attempt={job and job.get('attempt')} modelos={len(mine)}")
    if job and job["status"] != "SUCCEEDED":
        print(f"  job {jid}: worker={job.get('worker')} error_code={job.get('error_code')} "
              f"error={str(job.get('error'))[:400]}")
    return job


def holders(via: int, key: str) -> int | None:
    """Copias físicas de `key` en los 5 `store`; None si alguno no responde."""
    total = 0
    for n in L.NODES:
        inv = L.inventory(via, n, key)
        if inv is None:
            return None
        total += any(blob["key"] == key for blob in inv)
    return total


def s_n1(args: argparse.Namespace) -> None:
    token = ready()
    lead = place_leader(token, avoid=1)
    x = 2 if lead != 2 else 3
    minority = {1, x}
    majority = set(L.NODES) - minority
    maj = L.Failover(nodes=sorted(majority), start=min(majority), per_try=180, overall=200)
    mpg = register(maj, "auto-mpg/auto-mpg.csv")
    body = {"dataset_id": mpg, "algorithm": "linear_regression", "target": "mpg"}
    models = []
    for _ in range(2):
        job = wait_status(maj, submit(maj, body), ("SUCCEEDED", "FAILED"), 180)
        if not job or job["status"] != "SUCCEEDED":
            raise SystemExit(f"no hay modelo: {job}")
        models.append(job["model_id"])
    v1, v2 = models
    jid = long_job(maj, args)

    def deploy(model: str) -> None:
        r = maj.call("POST", f"/models/{model}/deploy")
        if not r.ok:
            raise RuntimeError(f"deploy falló: {r.status} {r.resp.body if r.resp else ''}")

    deploy(v1)
    url = L.api_url(x) + f"/inference/{v1}"
    probe = L.request("POST", url, {"features": {}}, timeout=30)
    names = L.parse_missing_features(probe.detail())
    feats = {"features": {k: 1.0 for k in names}}
    if not names or L.request("POST", url, feats, timeout=30).status != 200:
        raise SystemExit(f"no pude calentar v1 en n{x}: {probe.status} {probe.body}")
    record = L.meta_get(f"/v1/models/{v1}", token)
    key, original = record["artifact"]["key"], record["artifact"]["replicas"]
    was_minority = len({f"n{n}" for n in minority} & set(original))

    load = Load(majority, body)
    load.start()
    infer: list[tuple[int, L.Resp]] = []
    reads: list[L.Resp] = []
    min_jobs: list[str] = []
    stop_infer, stop_min = threading.Event(), threading.Event()

    def inference() -> None:
        while not stop_infer.is_set():
            t = L.now_ms()
            infer.append((t, L.request("POST", url, feats, timeout=30)))
            stop_infer.wait(1.0)

    def minority_client() -> None:
        while not stop_min.is_set():
            reads.append(L.request("GET", L.api_url(x) + "/jobs", timeout=15))
            key_ = uuid.uuid4().hex
            min_jobs.append(L.expected_job_id(key_))
            L.request("POST", L.api_url(x) + "/jobs", body, {"Idempotency-Key": key_}, timeout=15)

    threads = [threading.Thread(target=f, daemon=True) for f in (inference, minority_client)]
    stale_blobs, term0, term1 = None, None, None

    def until(seconds: float, since: int) -> None:
        time.sleep(max(0.0, seconds - (L.now_ms() - since) / 1000))

    try:
        term0 = (L.meta_status(x, token) or {}).get("term")
        a, b = partition(minority, majority)
        for t in threads:
            t.start()
        until(5, b)
        deploy(v2)
        until(20, b)
        ms, ds = L.meta_get("/v1/models", token), L.meta_get("/v1/datasets", token)
        stale_blobs = None if ms is None or ds is None else replicas_in(ms + ds, minority)
        until(36, b)
        stop_min.set()
        until(39, b)
        stop_infer.set()  # 6 s sin inferencias antes del heal
        until(45, b)
        term1 = (L.meta_status(x, token) or {}).get("term")
        th = L.now_ms()
    finally:
        stop_infer.set()
        stop_min.set()
        heal()
    healed = L.now_ms()
    for t in threads:
        t.join(timeout=30)

    first_after = L.request("POST", url, feats, timeout=30)
    last, t409 = first_after, None
    while L.now_ms() - healed < 20_000:
        if last.status == 409 and last.error_code() == "model_not_deployed":
            t409 = (L.now_ms() - healed) / 1000
            break
        time.sleep(0.5)
        last = L.request("POST", url, feats, timeout=30)
    evs = heal_rows(token, min(majority), a, th, healed, load)

    during = [o for o in load.ops if o.t0 >= a and o.t1 <= th]
    judge("N1.1", sum(not o.ok for o in during) if during else None, f"de {len(during)} ops")
    refused = [r for r in reads if r.status == 503 and r.error_code() == "cluster_unavailable"]
    judge("N1.2", len(refused) / len(reads) if reads else None, f"de {len(reads)} lecturas")
    judge("N1.3", round(L.pct([r.ms for r in reads], 0.5)) if reads else None)
    jobs = maj.call("GET", "/jobs")
    present = len({j["id"] for j in jobs.resp.body} & set(min_jobs)) if jobs.ok else None
    judge("N1.4", present, f"intentadas {len(min_jobs)}")
    early = [r for t, r in infer if b <= t <= b + 20_000]
    late = [r for t, r in infer if t >= b + 31_000]
    judge("N1.5", sum(r.status == 200 for r in early) / len(early) if early else None,
          f"de {len(early)}")
    judge("N1.6", sum(r.status == 503 for r in late) / len(late) if late else None, f"de {len(late)}")
    judge("N1.7", None if stale_blobs is None else int(stale_blobs == 0), f"con minoría: {stale_blobs}")
    expired = first(evs, "self_lease_expired", ctr=1)
    assigned = first(evs, "job_assigned", job_id=jid, attempt=2)
    judge("N1.8", (assigned["ms"] - expired["ms"]) / 1000 if expired and assigned else None,
          "" if expired and assigned else f"expired={bool(expired)} assigned={bool(assigned)}")
    judge("C7.1", majority_disruptions(evs, majority))
    judge("C7.2", sum(e["name"] == "became_leader" and b <= e["ms"] <= th for e in evs))
    final = one_model(maj, "N1.9", jid)
    since_cut = events(a)  # incluye lo ocurrido después de las filas del heal
    judge("H.5", term1 - term0 if term0 is not None and term1 is not None else None)
    judge("H.7", int(first_after.status == 503), f"{first_after.status} {first_after.error_code()}")
    judge("H.8", t409, f"último {last.status} {last.error_code()}")
    ms, ds = L.meta_get("/v1/models", token) or [], L.meta_get("/v1/datasets", token) or []
    registered = {m["artifact"]["key"] for m in ms} | {d["blob_key"] for d in ds if d.get("blob_key")}
    judge("H.9", len(minority_orphans(evs, registered)) if registered else None)
    record = L.meta_get(f"/v1/models/{v1}", token)
    copies = holders(min(majority), key)
    now = len(record["artifact"]["replicas"]) if record else None
    judge("H.10", None if copies is None or now is None else int(copies - now == was_minority),
          f"físicas={copies} registradas={now} originales en minoría={was_minority}")
    save("n1", {"job": final, "job_events": job_story(since_cut, jid), "leader": lead, "minority": sorted(minority), "cut": [a, b], "heal": [th, healed],
                "v1_replicas": original, "inference": [(t - b, r.status) for t, r in infer],
                "reads": [(r.status, r.error_code(), round(r.ms)) for r in reads],
                "events": [e for e in evs if e["name"] in
                           ("self_lease_expired", "runner_killed", "job_assigned", "became_leader",
                            "became_follower", "orphan_deleted", "blob_repaired")]})


def s_n3(args: argparse.Namespace) -> None:
    token = ready()
    place_leader(token, node=1)
    minority, majority = {1}, {2, 3, 4, 5}
    maj = L.Failover(nodes=sorted(majority), start=2, per_try=180, overall=200)
    mpg = register(maj, "auto-mpg/auto-mpg.csv")
    body = {"dataset_id": mpg, "algorithm": "linear_regression", "target": "mpg"}
    jid = long_job(maj, args)

    def datasets_on_n1() -> set | None:
        inv = L.inventory(1, 1, "datasets/")
        return None if inv is None else {blob["key"] for blob in inv}

    before = datasets_on_n1()
    load = Load(majority, body)
    load.start()
    plain: list = []
    smart: list = []
    stop = threading.Event()

    def client(fo: L.Failover, out: list) -> None:
        while not stop.is_set():
            out.append(fo.call("GET", "/jobs"))
            stop.wait(0.5)

    threads = [threading.Thread(target=client, args=(L.Failover(start=1, **kw), out), daemon=True)
               for kw, out in (({}, plain), ({"failover_503": True}, smart))]
    try:
        a, b = partition(minority, majority)
        for t in threads:
            t.start()
        L.request("POST", L.api_url(1) + "/datasets",
                  {"name": f"exp6-min-{uuid.uuid4().hex[:8]}", "path": "auto-mpg/auto-mpg.csv"},
                  timeout=45)
        after_upload = datasets_on_n1()
        time.sleep(max(0.0, 40 - (L.now_ms() - b) / 1000))
        stop.set()
        time.sleep(max(0.0, 45 - (L.now_ms() - b) / 1000))
        th = L.now_ms()
    finally:
        stop.set()
        heal()
    healed = L.now_ms()
    for t in threads:
        t.join(timeout=30)
    evs = heal_rows(token, 2, a, th, healed, load)

    plain = [o for o in plain if o.t1 <= th]
    smart = [o for o in smart if o.t1 <= th]
    judge("N3.1", sum(not o.ok for o in plain) / len(plain) if plain else None, f"de {len(plain)}")
    judge("N3.2", sum(not o.ok for o in smart) if smart else None, f"de {len(smart)}")
    judge("N3.3", round(smart[0].ms) if smart else None)
    judge("C7.1", majority_disruptions(evs, majority))
    final = one_model(maj, "N3.4", jid)
    since_cut = events(a)
    new = None if before is None or after_upload is None else len(after_upload - before)
    judge("N3.5", new)
    save("n3", {"job": final, "job_events": job_story(since_cut, jid), "cut": [a, b], "heal": [th, healed],
                "plain": [(o.status, o.node, round(o.ms)) for o in plain],
                "smart": [(o.status, o.node, round(o.ms)) for o in smart],
                "events": [e for e in evs if e["name"] in
                           ("self_lease_expired", "runner_killed", "job_assigned", "became_leader")]})


def s_s1(args: argparse.Namespace) -> None:
    ready()
    fo = L.Failover(start=1, per_try=60, overall=60)
    ds = register(fo, "auto-mpg/auto-mpg.csv")
    body = {"dataset_id": ds, "algorithm": "linear_regression", "target": "mpg"}

    def post(i: int) -> tuple[str, L.Resp]:
        key = uuid.uuid4().hex
        r = L.request("POST", L.api_url(1 + i % 5) + "/jobs", body, {"Idempotency-Key": key},
                      timeout=60)
        return L.expected_job_id(key), r

    results, threads = open_loop(post, 20, 30)
    join_all(threads)
    attempted = {jid for jid, _ in results}
    accepted = {jid for jid, r in results if r.status == 201}
    rejected = [r for _, r in results if r.status != 201]
    other = [r for r in rejected if not (r.status == 503 and r.error_code() == "submission_failed"
                                         and ("cola" in r.detail() or "queue_full" in r.detail()))]
    jobs, t0 = [], time.monotonic()
    while time.monotonic() - t0 < 900:
        got = fo.call("GET", "/jobs")
        if got.ok:
            jobs = got.resp.body
            if not [j for j in jobs if j["status"] in ("PENDING", "RUNNING")]:
                break
        time.sleep(3)
    report = L.exactly_once(attempted, accepted, [j["id"] for j in jobs])
    status = {j["id"]: j["status"] for j in jobs}
    complete = len(results) == 600 and bool(jobs)
    judge("S1.1", len(accepted) if complete else None, f"de {len(results)} respuestas")
    judge("S1.2", len(other) if complete else None,
          f"{[(r.status, r.error_code(), r.detail()[:60]) for r in other[:3]]}")
    judge("S1.3", L.violations(report) + len(report["unknown_resolved_present"]) if complete else None)
    judge("S1.4", round(L.pct([r.ms for _, r in results], 0.95)) if results else None)
    judge("S1.5", int(all(status.get(j) == "SUCCEEDED" for j in accepted)) if accepted else None)
    save("s1", {"report": report, "latency": L.summarize([r.ms for _, r in results]),
                "rejections": [(r.status, r.error_code(), r.detail()) for r in rejected[:5]]})


def s_s2(args: argparse.Namespace) -> None:
    ready()
    fo = L.Failover(start=1, per_try=60, overall=60)
    ds = register(fo, "auto-mpg/auto-mpg.csv")
    jid = submit(fo, {"dataset_id": ds, "algorithm": "linear_regression", "target": "mpg"})
    job = wait_status(fo, jid, ("SUCCEEDED", "FAILED"), 180)
    if not job or job["status"] != "SUCCEEDED":
        raise SystemExit(f"no hay modelo: {job}")
    url = L.api_url(1) + f"/inference/{job['model_id']}"
    dep = L.request("POST", L.api_url(1) + f"/models/{job['model_id']}/deploy", timeout=30)
    probe = L.request("POST", url, {"features": {}}, timeout=30)
    names = L.parse_missing_features(probe.detail())
    feats = {"features": {k: 1.0 for k in names}}
    if dep.status != 200 or not names or L.request("POST", url, feats, timeout=30).status != 200:
        raise SystemExit(f"no pude preparar la inferencia: {dep.status} {probe.status} {probe.body}")

    def measure() -> tuple[list, list]:
        box: dict[str, tuple] = {}

        def run(name: str, rate: float, fn) -> None:
            box[name] = open_loop(fn, rate, 25)

        drivers = [
            threading.Thread(target=run, args=("get", 20, lambda i: L.request(
                "GET", L.api_url(1) + "/jobs", timeout=90))),
            threading.Thread(target=run, args=("inf", 2, lambda i: L.request(
                "POST", url, feats, timeout=90))),
        ]
        for d in drivers:
            d.start()
        for d in drivers:
            d.join()
        for _, threads in box.values():
            join_all(threads)
        return box["get"][0], box["inf"][0]

    g0, i0 = measure()
    time.sleep(5)
    L.request("POST", url, feats, timeout=30)  # vista del puntero recién leída
    since = L.now_ms()
    try:
        for n in (2, 3, 4):
            L.kill_proc(n, "meta")
        g1, i1 = measure()
    finally:
        for n in (2, 3, 4):
            L.start_proc(n, "meta")
    logs = L.sh("docker", "logs", "--since", str(since // 1000), L.CONT(1), timeout=60)
    attempts = meta_attempts(logs.stdout + "\n" + logs.stderr, "/v1/jobs")

    def p95(rs: list) -> int | None:
        return round(L.pct([r.ms for r in rs], 0.95)) if rs else None

    def codes(rs: list) -> dict:
        out: dict[str, int] = {}
        for r in rs:
            out[f"{r.status} {r.error_code()}"] = out.get(f"{r.status} {r.error_code()}", 0) + 1
        return out

    control = p95(i0) if i0 and all(r.status == 200 for r in i0) else None
    if args.post:  # adenda: tras limitar las peticiones en espera
        judge("P2.0", control, f"inf={codes(i0)} get={codes(g0)}")
        judge("P2.1", p95(i1), f"{len(i1)} inferencias {codes(i1)}")
        judge("P2.2", sum(r.status == 200 for r in i1) / len(i1) if i1 else None)
        judge("P2.3", round(L.pct([r.ms for r in g1], 0.5)) if g1 else None)
        judge("P2.4", p95(g1), f"{len(g1)} GET {codes(g1)}")
        judge("P2.5", L.pct(attempts, 0.5), f"{len(attempts)} avisos")
    else:
        judge("S2.0", control, f"inf={codes(i0)} get={codes(g0)}")
        judge("S2.1", p95(i1), f"{len(i1)} inferencias {codes(i1)}")
        judge("S2.2", p95(g1), f"{len(g1)} GET {codes(g1)}")
        judge("S2.3", L.pct(attempts, 0.5), f"{len(attempts)} avisos")
    save("s2-post" if args.post else "s2", {name: {"latency": L.summarize([r.ms for r in rs]), "codes": codes(rs),
                       "ms": [round(r.ms) for r in rs]}
                for name, rs in (("get_quorum", g0), ("inf_quorum", i0),
                                 ("get_noquorum", g1), ("inf_noquorum", i1))})


SCENARIOS = {"c6": s_c6, "calib": s_calib, "bh": s_bh, "n1": s_n1, "n2": s_n2, "n3": s_n3, "s1": s_s1, "s2": s_s2}


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("scenario", choices=sorted(SCENARIOS))
    p.add_argument("--hidden", type=int, default=256)
    p.add_argument("--iter", type=int, default=30)
    p.add_argument("--post", action="store_true", help="s2: juzga las filas P2.* de la adenda")
    args = p.parse_args()
    SCENARIOS[args.scenario](args)


if __name__ == "__main__":
    main()
