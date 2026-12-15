#!/usr/bin/env python3
"""Experimentos del Bloque 2 sobre el grupo Raft de `meta` (docs/EXPERIMENTOS_BLOQUE_2.md).

Mide, desde FUERA, lo que ve un cliente: cuánto tarda en volver a aceptar escrituras tras
un fallo («apagón»), cuánto tarda en haber un nuevo líder (con los logs de las réplicas),
cuántas elecciones hicieron falta, y si alguna escritura confirmada se perdió o se duplicó.

Escenarios:  form | f1-leader | two-failures | f5-follower | f5-leader
Backends:    docker (usa scripts/faults/*, el clúster real)  |  local (procesos; SOLO autocomprobación)

Uso:
  python3 scripts/experiments/meta_experiments.py form
  python3 scripts/experiments/meta_experiments.py f1-leader --trials 8
  python3 scripts/experiments/meta_experiments.py two-failures --variant procesos|nodos|mixto --trials 5
  python3 scripts/experiments/meta_experiments.py f5-follower --isolate-s 6
  python3 scripts/experiments/meta_experiments.py f5-leader --isolate-s 6

Solo stdlib. Guarda la evidencia cruda en experiments/fase2/meta/<escenario>-<UTC>.json
"""
from __future__ import annotations

import argparse
import calendar
import concurrent.futures as cf
import datetime as dt
import json
import os
import pathlib
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

NODES = ["n1", "n2", "n3", "n4", "n5"]
ROOT = pathlib.Path(__file__).resolve().parents[2]


# --------------------------------------------------------------------------- HTTP

def http(method, url, token, body=None, timeout=1.5):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            return r.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read())
        except Exception:
            return e.code, None
    except (urllib.error.URLError, OSError, TimeoutError, ValueError) as e:
        return None, str(e)


def parse_ts(s: str) -> float:
    m = re.match(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d+))?Z", s)
    base = calendar.timegm(time.strptime(m.group(1), "%Y-%m-%dT%H:%M:%S"))
    return base + (float("0." + m.group(2)) if m.group(2) else 0.0)


def iso(epoch: float) -> str:
    return dt.datetime.fromtimestamp(epoch, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(len(xs) * p / 100))] if xs else float("nan")


# --------------------------------------------------------------------------- backends

class Backend:
    token = ""
    name = "?"

    def url(self, node): raise NotImplementedError
    def kill(self, target): raise NotImplementedError          # -> (epoch, exact)
    def restart(self, target): raise NotImplementedError
    def partition(self, node): raise NotImplementedError       # -> (epoch, exact)
    def heal(self): raise NotImplementedError
    def logs(self, since): raise NotImplementedError           # -> [dict]
    def inside_status(self, node): return None                 # vista desde DENTRO del nodo
    def inside_stream(self, node): return None                 # muestreo continuo desde dentro

    def parse_logs(self, text, node):
        out = []
        for line in text.splitlines():
            i = line.find("{")
            if i < 0:
                continue
            try:
                d = json.loads(line[i:])
            except ValueError:
                continue
            if "ts" in d and "event" in d:
                d.setdefault("node_id", node)
                out.append(d)
        return out


class DockerBackend(Backend):
    name = "docker"

    def __init__(self):
        self.token = os.environ.get("STORM_TOKEN_CLIENT", "")
        env = ROOT / ".env"
        if not self.token and env.exists():
            for line in env.read_text().splitlines():
                if line.startswith("STORM_TOKEN_CLIENT="):
                    self.token = line.split("=", 1)[1].strip()
        if not self.token:
            sys.exit("falta STORM_TOKEN_CLIENT (variable de entorno o .env)")

    def url(self, node): return f"http://127.0.0.1:{9000 + int(node[1:])}"

    def _script(self, *args):
        t0 = time.time()
        p = subprocess.run(["bash", *args], cwd=ROOT, capture_output=True, text=True)
        if p.returncode != 0:
            sys.exit(f"falló {' '.join(args)} (rc={p.returncode}):\n{p.stdout}\n{p.stderr}")
        m = re.search(r"TRIGGER\D{0,40}?(\d{13})", p.stdout + p.stderr)
        if m:
            return int(m.group(1)) / 1000.0, True
        print(f"  [aviso] no se encontró la línea TRIGGER en la salida de {args[0]}; se usa el fin del script "
              f"(sobreestima unos cientos de ms):\n{p.stdout}", file=sys.stderr)
        return time.time(), False

    def kill(self, target): return self._script("scripts/faults/f1_kill.sh", target)
    def restart(self, target): self._script("scripts/faults/f2_restart.sh", target)
    def partition(self, node): return self._script("scripts/faults/f5_partition.sh", node)
    def heal(self): self._script("scripts/faults/f7_heal.sh")
    def partition_groups(self, a, b): return self._script("scripts/faults/f6_partition.sh", ",".join(a), ",".join(b))

    def logs(self, since):
        out = []
        for n in NODES:
            p = subprocess.run(["docker", "logs", "--since", iso(since), f"storm-{n}-1"],
                               cwd=ROOT, capture_output=True, text=True)
            out += self.parse_logs(p.stdout + p.stderr, n)
        return out

    def inside_stream(self, node):
        """Un único `docker exec` que imprime {t,role,term} cada 50 ms (t = epoch ms del host)."""
        code = ("import os,time,json,urllib.request\n"
                "tok=os.environ['STORM_TOKEN_CLIENT']\n"
                "while True:\n"
                " t=int(time.time()*1000)\n"
                " try:\n"
                "  r=urllib.request.Request('http://127.0.0.1:7001/v1/status',headers={'Authorization':'Bearer '+tok})\n"
                "  x=json.loads(urllib.request.urlopen(r,timeout=0.3).read())\n"
                "  print(json.dumps({'t':t,'role':x['role'],'term':x['term']}),flush=True)\n"
                " except Exception: pass\n"
                " time.sleep(0.05)\n")
        return subprocess.Popen(["docker", "exec", f"storm-{node}-1", "python3", "-u", "-c", code],
                                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)

    def inside_status(self, node):
        code = ("import os,urllib.request;r=urllib.request.Request('http://127.0.0.1:7001/v1/status',"
                "headers={'Authorization':'Bearer '+os.environ['STORM_TOKEN_CLIENT']});"
                "print(urllib.request.urlopen(r,timeout=1).read().decode())")
        p = subprocess.run(["docker", "exec", f"storm-{node}-1", "python3", "-c", code],
                           cwd=ROOT, capture_output=True, text=True, timeout=10)
        try:
            return json.loads(p.stdout)
        except ValueError:
            return None


class LocalBackend(Backend):
    """Procesos reales del binario `meta` en esta máquina. SOLO para autocomprobar el arnés."""
    name = "local"

    def __init__(self, binary, base_port=7101):
        self.token = "tc"
        self.bin, self.base = binary, base_port
        self.dir = pathlib.Path(tempfile.mkdtemp(prefix="storm-local-"))
        self.procs = {}
        self.peers = ",".join(f"{n}=127.0.0.1:{base_port + i}" for i, n in enumerate(NODES))
        for n in NODES:
            self.start(n)

    def url(self, node): return f"http://127.0.0.1:{self.base + NODES.index(node)}"

    def start(self, node):
        env = {"PATH": os.environ.get("PATH", ""), "STORM_NODE_ID": node,
               "STORM_LISTEN": f"127.0.0.1:{self.base + NODES.index(node)}", "STORM_DATA_DIR": str(self.dir / node),
               "STORM_META_PEERS": self.peers, "STORM_TOKEN_CLIENT": "tc", "STORM_TOKEN_WORKER": "tw", "STORM_TOKEN_NODE": "tn"}
        log = open(self.dir / f"{node}.log", "ab")
        self.procs[node] = subprocess.Popen([self.bin], env=env, stdout=subprocess.DEVNULL, stderr=log, start_new_session=True)

    def kill(self, target):
        node = target.split(":")[0]
        t = time.time()
        self.procs[node].kill()
        self.procs[node].wait()
        return t, True

    def restart(self, target): self.start(target.split(":")[0])
    def partition(self, node): raise NotImplementedError("el backend local no emula particiones de red")
    def heal(self): raise NotImplementedError

    def logs(self, since):
        out = []
        for n in NODES:
            f = self.dir / f"{n}.log"
            if f.exists():
                out += [d for d in self.parse_logs(f.read_text(), n) if parse_ts(d["ts"]) >= since]
        return out

    def close(self):
        for p in self.procs.values():
            if p.poll() is None:
                p.kill()
        shutil.rmtree(self.dir, ignore_errors=True)


# --------------------------------------------------------------------------- observación

def status_all(be, nodes=NODES, timeout=0.5):
    def one(n):
        code, body = http("GET", be.url(n) + "/v1/status", be.token, timeout=timeout)
        return n, (body if code == 200 else None)
    with cf.ThreadPoolExecutor(len(nodes)) as ex:
        return dict(ex.map(one, nodes))


def leader_of(sts):
    best = None
    for n, s in sts.items():
        if s and s["role"] == "leader" and (best is None or s["term"] >= best[1]):
            best = (n, s["term"])
    return best or (None, 0)


def wait_stable_leader(be, timeout=30, settle=1.0, nodes=NODES, exclude=()):
    """Un líder que al menos 3 réplicas alcanzables reconocen en su mandato, durante `settle` s."""
    deadline, since, cand = time.time() + timeout, None, None
    while time.time() < deadline:
        sts = status_all(be, [n for n in nodes if n not in exclude])
        l, term = leader_of(sts)
        agree = sum(1 for s in sts.values() if s and s["term"] == term and (s["leader"] or {}).get("node_id") == l) if l else 0
        if l and agree >= 3 and (l, term) == cand:
            if time.time() - since >= settle:
                return l, term
        else:
            cand, since = ((l, term) if l and agree >= 3 else None), time.time()
        time.sleep(0.05)
    sys.exit(f"no hay líder estable tras {timeout} s; estados: {json.dumps(status_all(be), default=str)[:600]}")


class Writer(threading.Thread):
    """Un cliente que crea jobs de uno en uno; reintenta el MISMO id hasta confirmarse (como el Bloque 5)."""

    def __init__(self, be, prefix, dataset_id, timeout=0.6):
        super().__init__(daemon=True)
        self.be, self.prefix, self.ds, self.timeout = be, prefix, dataset_id, timeout
        self.stop_flag = threading.Event()
        self.acks = []        # (t_ack, id)
        self.attempts = []    # (t, id, clase)
        self.inflight = None
        self.target, self.rr = NODES[0], 0

    def run(self):
        k = 0
        while not self.stop_flag.is_set():
            jid = f"{self.prefix}-{k}"
            self.inflight = jid
            body = {"id": jid, "dataset_id": self.ds, "algorithm": "mlp", "params": {"epochs": 1}}
            while not self.stop_flag.is_set():
                t = time.time()
                code, resp = http("POST", self.be.url(self.target) + "/v1/jobs", self.be.token, body, self.timeout)
                if code in (200, 201):
                    self.attempts.append((t, jid, "ack"))
                    self.acks.append((time.time(), jid))
                    self.inflight = None
                    break
                err = resp.get("error") if isinstance(resp, dict) else None
                if code == 503 and err == "not_leader":
                    self.attempts.append((t, jid, "not_leader"))
                    hint = (resp.get("leader") or {}).get("node_id")
                    self.target = hint if hint in NODES else self._next()
                elif code == 503:
                    self.attempts.append((t, jid, "no_quorum_unknown" if resp.get("outcome") == "unknown" else "no_quorum"))
                    self.target = self._next()
                elif code is None:
                    self.attempts.append((t, jid, "conn_error"))
                    self.target = self._next()
                else:
                    self.attempts.append((t, jid, f"http_{code}"))
                    self.target = self._next()
                time.sleep(0.01)
            k += 1

    def _next(self):
        self.rr += 1
        return NODES[self.rr % len(NODES)]

    def stop(self):
        self.stop_flag.set()
        self.join(5)


def blackout(acks, t0):
    """Segundos desde t0 hasta la primera escritura confirmada posterior (None si no hubo)."""
    after = [t for t, _ in acks if t > t0]
    return (min(after) - t0) if after else None


def max_gap(acks, a, b):
    ts = [t for t, _ in acks if a <= t <= b]
    return max((y - x for x, y in zip(ts, ts[1:])), default=float("nan"))


def final_check(be, writer, timeout=30):
    """Todo lo confirmado existe UNA vez; nada sin confirmar salvo el id en vuelo."""
    l, _ = wait_stable_leader(be, timeout, settle=0.5)
    deadline = time.time() + timeout
    ids = None
    while time.time() < deadline:
        code, body = http("GET", be.url(l) + "/v1/jobs", be.token, timeout=3)
        if code == 200:
            ids = [j["id"] for j in body if j["id"].startswith(writer.prefix + "-")]
            break
        time.sleep(0.1)
    acked = {i for _, i in writer.acks}
    if ids is None:
        return {"ok": False, "motivo": "no se pudo leer la lista de jobs"}
    have = set(ids)
    missing = sorted(acked - have)
    extra = sorted(have - acked - ({writer.inflight} if writer.inflight else set()))
    return {"ok": not missing and not extra and len(ids) == len(have), "confirmados": len(acked), "en_el_estado": len(ids),
            "perdidos": missing, "no_confirmados_presentes": extra, "duplicados": len(ids) - len(have),
            "en_vuelo_aplicado": bool(writer.inflight and writer.inflight in have)}


def wait_caught_up(be, node, timeout=30):
    t0 = time.time()
    while time.time() - t0 < timeout:
        sts = status_all(be)
        l, term = leader_of(sts)
        s = sts.get(node)
        if l and s and s["role"] == "follower" and s["term"] == term and s["last_index"] == sts[l]["last_index"] \
                and s["commit_index"] == sts[l]["commit_index"]:
            return time.time() - t0
        time.sleep(0.1)
    return None


def setup_dataset(be, tag):
    l, _ = wait_stable_leader(be)
    ds = f"d-{tag}"
    body = {"id": ds, "name": f"exp-{tag}", "path": "x.csv", "format": "csv", "size_bytes": 1}
    for _ in range(100):
        code, _ = http("POST", be.url(l) + "/v1/datasets", be.token, body, 2)
        if code in (200, 201):
            return ds
        l, _ = wait_stable_leader(be, settle=0.2)
    sys.exit("no se pudo crear el dataset de la prueba")


def election_events(logs, t0):
    ev = [d for d in logs if parse_ts(d["ts"]) >= t0 - 0.001]
    leaders = sorted((parse_ts(d["ts"]), d["node_id"], d.get("term")) for d in ev if d["event"] == "became_leader")
    cands = [d for d in ev if d["event"] == "became_candidate"]
    return leaders, cands


# --------------------------------------------------------------------------- escenarios

def trial_kill(be, variant, n, tag):
    """F1 sobre el líder (variant=None) o dos fallos simultáneos (procesos|nodos|mixto)."""
    ds = setup_dataset(be, f"{tag}-{n}")
    L, term0 = wait_stable_leader(be)
    others = [x for x in NODES if x != L]
    F = others[n % len(others)]
    G = others[(n + 1) % len(others)]
    if variant is None:
        targets = [f"{L}:meta"]
    elif variant == "procesos":
        targets = [f"{L}:meta", f"{F}:meta"]
    elif variant == "nodos":
        targets = [L, F]
    elif variant == "mixto":
        targets = [L, f"{F}:meta"]
    else:
        sys.exit("variante desconocida")
    w = Writer(be, f"{tag}{n}", ds)
    w.start()
    time.sleep(1.0)
    res = {}
    with cf.ThreadPoolExecutor(len(targets)) as ex:   # simultáneos
        trig = list(ex.map(be.kill, targets))
    t0 = min(t for t, _ in trig)
    exact = all(e for _, e in trig)
    killed = {t.split(":")[0] for t in targets}
    alive = [x for x in NODES if x not in killed]
    t_seen = None
    deadline = t0 + 20
    while time.time() < deadline:
        l2, term2 = leader_of(status_all(be, alive))
        if l2 and l2 not in killed and term2 > term0:
            t_seen = time.time() - t0
            break
        time.sleep(0.02)
    time.sleep(2.0)
    w.stop()
    leaders, cands = election_events(be.logs(t0 - 1), t0)
    t_elected = (leaders[0][0] - t0) if leaders else None
    l_after, term_after = leader_of(status_all(be, alive))
    res.update({
        "lider_inicial": L, "mandato_inicial": term0, "objetivos": targets, "disparo_exacto": exact,
        "separacion_disparos_s": round(max(t for t, _ in trig) - t0, 3),
        "nuevo_lider_visto_s": t_seen, "nuevo_lider_en_logs_s": t_elected,
        "apagon_escrituras_s": blackout(w.acks, t0), "mayor_hueco_entre_acks_s": max_gap(w.acks, t0 - 0.5, t0 + 6),
        "elecciones_iniciadas": len(cands), "mandatos_consumidos": (term_after - term0) if l_after else None,
        "nuevo_lider": l_after, "intentos": {k: sum(1 for _, _, c in w.attempts if c == k) for k in sorted({c for _, _, c in w.attempts})},
    })
    # reinicio y puesta al día
    for t in targets:
        be.restart(t)
    res["puesta_al_dia_s"] = {x: wait_caught_up(be, x) for x in sorted(killed)}
    res["comprobacion_exactamente_una_vez"] = final_check(be, w)
    return res


def trial_partition(be, kind, n, isolate_s, tag):
    ds = setup_dataset(be, f"{tag}-{n}")
    L, term0 = wait_stable_leader(be)
    victim = L if kind == "leader" else [x for x in NODES if x != L][n % 4]
    w = Writer(be, f"{tag}{n}", ds)
    w.start()
    time.sleep(1.0)
    samples, stream = [], be.inside_stream(victim)
    if stream:
        import threading
        def _read():
            for line in stream.stdout:
                try: samples.append(json.loads(line))
                except ValueError: pass
        threading.Thread(target=_read, daemon=True).start()
        time.sleep(0.6)          # el muestreador ya corre antes de aislar
    t0, exact = be.partition(victim)
    inside, t_step_down = [], None
    end = t0 + isolate_s
    if stream:
        while time.time() < end:
            time.sleep(0.1)
        stream.kill()
        for x in list(samples):
            ts = x["t"] / 1000.0
            if ts >= t0:
                inside.append({"t": round(ts - t0, 3), "role": x["role"], "term": x["term"]})
                if kind == "leader" and t_step_down is None and x["role"] != "leader":
                    t_step_down = ts - t0
    else:
        while time.time() < end:
            s = be.inside_status(victim)
            now = time.time()
            if s:
                inside.append({"t": round(now - t0, 3), "role": s["role"], "term": s["term"]})
                if kind == "leader" and t_step_down is None and s["role"] != "leader":
                    t_step_down = now - t0
            time.sleep(0.1)
    others = [x for x in NODES if x != victim]
    l_mid, term_mid = leader_of(status_all(be, others))
    t_heal0 = time.time()
    be.heal()
    time.sleep(0.3)
    t_healed = time.time()
    time.sleep(6.0)
    sts = status_all(be)
    l_after, term_after = leader_of(sts)
    catch = wait_caught_up(be, victim, 30)
    w.stop()
    leaders, cands = election_events(be.logs(t0 - 1), t0)
    return {
        "victima": victim, "era_lider": victim == L, "lider_inicial": L, "mandato_inicial": term0, "disparo_exacto": exact,
        "lider_durante_el_aislamiento": l_mid, "mandato_durante": term_mid,
        "lider_tras_reparar": l_after, "mandato_final": term_after,
        "el_aislado_dejo_de_ser_lider_s": t_step_down,
        "mandato_max_visto_en_el_aislado": max((x["term"] for x in inside), default=None),
        "roles_vistos_en_el_aislado": sorted({x["role"] for x in inside}),
        "apagon_escrituras_al_aislar_s": blackout(w.acks, t0),
        "mayor_hueco_entre_acks_al_reparar_s": max_gap(w.acks, t_heal0 - 0.2, t_healed + 6),
        "mayor_hueco_entre_acks_al_aislar_s": max_gap(w.acks, t0 - 0.2, t0 + 4),
        "elecciones_iniciadas_total": len(cands), "lideres_elegidos": [(round(t - t0, 3), n, term) for t, n, term in leaders],
        "puesta_al_dia_tras_reparar_s": catch, "comprobacion_exactamente_una_vez": final_check(be, w),
    }


class GroupWriter(Writer):
    """Escritor atado a un grupo de nodos: nunca sigue una pista de líder fuera de su grupo
    (el host llega a todos los puertos aunque la red esté partida; seguirla daría acks espurios)."""

    def __init__(self, be, prefix, dataset_id, nodes, timeout=0.6):
        super().__init__(be, prefix, dataset_id, timeout)
        self.nodes = list(nodes)
        self.target = self.nodes[0]

    def _next(self):
        self.rr += 1
        return self.nodes[self.rr % len(self.nodes)]

    def run(self):
        k = 0
        while not self.stop_flag.is_set():
            jid = f"{self.prefix}-{k}"
            self.inflight = jid
            body = {"id": jid, "dataset_id": self.ds, "algorithm": "mlp", "params": {"epochs": 1}}
            while not self.stop_flag.is_set():
                t = time.time()
                code, resp = http("POST", self.be.url(self.target) + "/v1/jobs", self.be.token, body, self.timeout)
                if code in (200, 201):
                    self.attempts.append((t, jid, "ack"))
                    self.acks.append((time.time(), jid))
                    self.inflight = None
                    break
                err = resp.get("error") if isinstance(resp, dict) else None
                cls = f"http_{code}" if code not in (None, 503) else ("conn_error" if code is None else (err or "503"))
                self.attempts.append((t, jid, cls))
                hint = (resp.get("leader") or {}).get("node_id") if isinstance(resp, dict) and isinstance(resp.get("leader"), dict) else None
                self.target = hint if hint in self.nodes else self._next()
                time.sleep(0.05)
            k += 1


def trial_f6(be, side, n, isolate_s, tag):
    ds = setup_dataset(be, f"{tag}-{n}")
    L, term0 = wait_stable_leader(be)
    others = [x for x in NODES if x != L]
    A = [L, others[n % 4]] if side == "minoria" else [others[n % 4], others[(n + 1) % 4]]
    B = [x for x in NODES if x not in A]
    wmaj = Writer(be, f"{tag}{n}", ds)
    wmaj.start()
    time.sleep(1.0)
    samples, stream = [], be.inside_stream(A[0])
    if stream:
        def _read():
            for line in stream.stdout:
                try: samples.append(json.loads(line))
                except ValueError: pass
        threading.Thread(target=_read, daemon=True).start()
        time.sleep(0.6)
    t0, exact = be.partition_groups(A, B)
    alcanzable = {x: (st is not None) for x, st in status_all(be, A).items()}
    wmin = GroupWriter(be, f"{tag}{n}m", ds, A)
    wmin.start()
    while time.time() < t0 + isolate_s:
        time.sleep(0.1)
    l_mid, term_mid = leader_of(status_all(be, B))
    wmin.stop()
    inside, t_step = [], None
    if stream:
        stream.kill()
        for x in list(samples):
            ts = x["t"] / 1000.0
            if ts >= t0:
                inside.append({"t": round(ts - t0, 3), "role": x["role"], "term": x["term"]})
                if A[0] == L and t_step is None and x["role"] != "leader":
                    t_step = ts - t0
    t_heal0 = time.time()
    be.heal()
    time.sleep(0.3)
    t_healed = time.time()
    time.sleep(6.0)
    l_after, term_after = leader_of(status_all(be))
    catch = {x: wait_caught_up(be, x, 30) for x in A}
    wmaj.stop()
    leaders, cands = election_events(be.logs(t0 - 5), t0)
    lb = [(round(t - t0, 3), nn, term) for t, nn, term in leaders if nn in B and term > term0]
    # seguridad: nada enviado a la minoría puede existir en el estado final
    l, _ = wait_stable_leader(be, 30, settle=0.5)
    code, body = http("GET", be.url(l) + "/v1/jobs", be.token, timeout=5)
    present = {j.get("id") for j in (body or [])} if code == 200 and isinstance(body, list) else None
    min_ids = {jid for _, jid, _ in wmin.attempts}
    leaked = sorted(min_ids & present) if present is not None else None
    classes = {}
    for _, _, c in wmin.attempts:
        classes[c] = classes.get(c, 0) + 1
    return {
        "lado_del_lider": side, "lider_inicial": L, "mandato_inicial": term0, "minoria": A, "mayoria": B,
        "disparo_exacto": exact, "minoria_alcanzable_desde_host": alcanzable,
        "lider_mayoria_durante": l_mid, "mandato_durante": term_mid,
        "nuevo_lider_en_mayoria_s": (lb[0][0] if lb else None), "lideres_en_mayoria": lb,
        "lider_abdica_s": t_step, "roles_vistos_en_A0": sorted({x["role"] for x in inside}),
        "mandato_max_visto_en_A0": max((x["term"] for x in inside), default=None),
        "acks_de_la_minoria": len(wmin.acks), "intentos_minoria_por_clase": classes,
        "ids_de_la_minoria_presentes_tras_reparar": leaked,
        "lider_tras_reparar": l_after, "mandato_final": term_after,
        "mayor_hueco_al_partir_s": max_gap(wmaj.acks, t0 - 0.5, t0 + 4),
        "mayor_hueco_entre_acks_al_reparar_s": max_gap(wmaj.acks, t_heal0 - 0.2, t_healed + 6),
        "puesta_al_dia_tras_reparar_s": {k: v for k, v in catch.items()},
        "p2_ok": len(wmin.acks) == 0 and leaked == [],
        "comprobacion_exactamente_una_vez": final_check(be, wmaj),
    }



def summarize(trials, key, label, pred=""):
    xs = [t[key] for t in trials if isinstance(t.get(key), (int, float))]
    if not xs:
        print(f"  {label}: sin datos")
        return
    print(f"  {label}: n={len(xs)} mín={min(xs):.3f} mediana={statistics.median(xs):.3f} p95={pct(xs, 95):.3f} máx={max(xs):.3f} s {pred}")


def save(be, name, data):
    d = ROOT / "experiments" / "fase2" / "meta"
    d.mkdir(parents=True, exist_ok=True)
    path = d / f"{name}-{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%d-%H%M%S')}.json"
    path.write_text(json.dumps({"backend": be.name, "fecha": iso(time.time()), **data}, indent=2, default=str))
    print(f"evidencia: {path.relative_to(ROOT)}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("scenario", choices=["form", "f1-leader", "two-failures", "f5-follower", "f5-leader", "f6-lider-minoria", "f6-lider-mayoria"])
    ap.add_argument("--backend", choices=["docker", "local"], default="docker")
    ap.add_argument("--local-binary", default="")
    ap.add_argument("--trials", type=int, default=5)
    ap.add_argument("--variant", choices=["procesos", "nodos", "mixto"], default="procesos")
    ap.add_argument("--isolate-s", type=float, default=6.0)
    a = ap.parse_args()
    be = DockerBackend() if a.backend == "docker" else LocalBackend(a.local_binary)
    tag = re.sub(r"\W", "", a.scenario)[:6] + str(int(time.time()) % 100000)
    try:
        if a.scenario == "form":
            l, term = wait_stable_leader(be)
            sts = status_all(be)
            print(f"líder estable: {l} (mandato {term}); roles: " + ", ".join(f"{n}={s['role'] if s else 'SIN RESPUESTA'}" for n, s in sts.items()))
            ds = setup_dataset(be, tag)
            code, body = http("GET", be.url(l) + "/v1/datasets/" + ds, be.token, timeout=2)
            print(f"escritura + lectura linealizable en el líder: {'OK' if code == 200 else 'FALLO ' + str(code)}")
            save(be, "form", {"lider": l, "mandato": term, "estados": sts})
            return
        trials = []
        for n in range(a.trials):
            print(f"-- prueba {n + 1}/{a.trials}")
            if a.scenario == "f1-leader":
                t = trial_kill(be, None, n, tag)
            elif a.scenario == "two-failures":
                t = trial_kill(be, a.variant, n, tag)
            elif a.scenario.startswith("f6"):
                t = trial_f6(be, "minoria" if a.scenario == "f6-lider-minoria" else "mayoria", n, a.isolate_s, tag)
            else:
                t = trial_partition(be, "leader" if a.scenario == "f5-leader" else "follower", n, a.isolate_s, tag)
            trials.append(t)
            ok = t["comprobacion_exactamente_una_vez"]
            print("   " + json.dumps({k: v for k, v in t.items() if k not in ("comprobacion_exactamente_una_vez", "intentos")}, default=str))
            print(f"   exactamente-una-vez: {'OK' if ok['ok'] else 'FALLO'} {json.dumps(ok, default=str)}")
        print(f"== resumen {a.scenario} ({a.backend})")
        if a.scenario in ("f1-leader", "two-failures"):
            one = a.scenario == "f1-leader"
            summarize(trials, "nuevo_lider_en_logs_s", "nuevo líder (logs)",
                      "[predicción: mediana 0,58–0,72; p95 <1,1; máx <2,2]" if one else "[predicción: mediana 0,62–0,85; p95 <1,8; máx <3,0]")
            summarize(trials, "apagon_escrituras_s", "apagón de escrituras", "[predicción: ≈ nuevo líder + 0,03–0,06]")
            summarize(trials, "elecciones_iniciadas", "elecciones iniciadas", "[predicción: 1 en ≥90 % de pruebas]" if one else "[predicción: 1 en ≈85 %; con 3 vivos un voto dividido obliga a repetir]")
        elif a.scenario.startswith("f6"):
            summarize(trials, "nuevo_lider_en_mayoria_s", "nuevo líder en la mayoría", "[P1: mediana 0,5–0,9; máx ≤ 1,1 si el líder estaba en la minoría]")
            summarize(trials, "lider_abdica_s", "el líder de la minoría abdica", "[P3: máx ≤ 1,0; mediana ≈ 0,5]")
            summarize(trials, "mayor_hueco_entre_acks_al_reparar_s", "mayor hueco al reparar", "[P6: 0,6–1,2 si la minoría depone al líder]")
            print(f"  P2 (0 acks de la minoría y ningún id suyo en el estado): {sum(1 for t in trials if t['p2_ok'])}/{len(trials)} pruebas")
            print(f"  acks de la minoría en total: {sum(t['acks_de_la_minoria'] for t in trials)}")
            print(f"  minoría alcanzable desde el host: {all(all(t['minoria_alcanzable_desde_host'].values()) for t in trials)}")
        else:
            summarize(trials, "el_aislado_dejo_de_ser_lider_s", "el líder aislado abdica", "[predicción: mediana ≈ 0,75; máx ≤ 1,05]")
            summarize(trials, "mayor_hueco_entre_acks_al_reparar_s", "mayor hueco de escrituras al reparar", "[sin Pre-Vote: 0,6–1,2 si el aislado depone al líder]")
            summarize(trials, "puesta_al_dia_tras_reparar_s", "puesta al día del aislado")
        bad = [i for i, t in enumerate(trials) if not t["comprobacion_exactamente_una_vez"]["ok"]]
        print(f"  comprobación exactamente-una-vez: {'TODAS OK' if not bad else 'FALLÓ en las pruebas ' + str(bad)}")
        save(be, a.scenario, {"parametros": vars(a), "pruebas": trials})
        sys.exit(1 if bad else 0)
    finally:
        if isinstance(be, LocalBackend):
            be.close()


if __name__ == "__main__":
    main()
