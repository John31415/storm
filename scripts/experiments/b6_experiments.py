#!/usr/bin/env python3
"""Campaña del Bloque 6 (docs/EXPERIMENTOS_BLOQUE_6.md). Solo stdlib.

Uso:  python3 scripts/experiments/b6_experiments.py c6
      python3 scripts/experiments/b6_experiments.py calib [--hidden 256] [--iter 30]
`c6` se ejecuta primero: si falla, no se mide nada más. `calib` no juzga predicciones: busca
los parámetros de un «job largo» (>= 30 s).
"""
from __future__ import annotations

import argparse
import json
import sys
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


# --- escenarios -----------------------------------------------------------------------------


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


SCENARIOS = {"c6": s_c6, "calib": s_calib}


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("scenario", choices=sorted(SCENARIOS))
    p.add_argument("--hidden", type=int, default=256)
    p.add_argument("--iter", type=int, default=30)
    args = p.parse_args()
    SCENARIOS[args.scenario](args)


if __name__ == "__main__":
    main()
