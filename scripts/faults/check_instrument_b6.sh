#!/usr/bin/env bash
# Comprueba las suposiciones H6-1, H6-2 y H6-8 de docs/PARTICION.md sobre el clúster real.
# Requiere el clúster levantado. Repara la red al salir.
# Uso: bash scripts/faults/check_instrument_b6.sh
source "$(dirname "$0")/lib.sh"

PROBE='
import socket, time
for name in ("n5", "n1"):
    t = time.monotonic()
    try:
        out = socket.gethostbyname(name)
    except OSError as e:
        out = "ERROR " + str(e)
    print(f"  resolve {name}: {out} ({(time.monotonic() - t) * 1000:.0f} ms)")
    for port in (7001, 7002):
        t = time.monotonic()
        try:
            socket.create_connection((name, port), timeout=1).close()
            out = "OK"
        except OSError as e:
            out = "ERROR " + str(e)
        print(f"  connect {name}:{port}: {out} ({(time.monotonic() - t) * 1000:.0f} ms)")
'

probe() { docker exec "$(ctr_name n5)" python -c "$PROBE"; }
ifaces() { docker exec "$(ctr_name n5)" sh -c "tail -n +3 /proc/net/dev | cut -d: -f1 | tr -d ' ' | tr '\n' ' '"; echo; }
host_port() {
  curl -s -o /dev/null -m 3 -w "  API de n5 desde el host: HTTP %{http_code}\n" "http://127.0.0.1:$(api_port n5)/healthz" || true
}
heal() { bash scripts/faults/f7_heal.sh >/dev/null; }
trap heal EXIT

echo "== 0. Sin fallo (control)"; probe; echo -n "  interfaces: "; ifaces; host_port

echo "== 1. F5 (network disconnect n5)"
bash scripts/faults/f5_partition.sh n5 >/dev/null
probe; host_port
heal
echo -n "  interfaces tras heal: "; ifaces

echo "== 2. F6 como 4|1"
bash scripts/faults/f6_partition.sh "n5" "n1,n2,n3,n4" >/dev/null
probe; echo -n "  interfaces: "; ifaces; host_port
heal
echo -n "  interfaces tras heal: "; ifaces; host_port
