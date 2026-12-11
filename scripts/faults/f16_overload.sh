#!/usr/bin/env bash
# F16 — Overload.  Carga sostenida de POST /jobs sobre la API de un nodo, por encima de lo que
# aguanta (se sube --rate hasta que aparezcan 5xx, timeouts o latencias que se disparan).
# Uso: bash scripts/faults/f16_overload.sh [nodo=n1] [--rate R] [--seconds S] [--workers W] [--out DIR]
# Alcance del Bloque 1: con el backend simulado mide la API y el FakeCluster, no workers reales.
source "$(dirname "$0")/lib.sh"
covers "F16 (Overload)"
node="n1"
if [ $# -ge 1 ] && [[ "$1" != --* ]]; then node="$1"; shift; fi
is_node "$node" || die "nodo inválido '$node'"
port=$((8000 + ${node#n}))
base="http://127.0.0.1:${port}"
curl -sf -m 3 "$base/healthz" >/dev/null || die "la API de $node no responde en $base (¿está el nodo aislado o caído?)"
trigger "load $node $*"
python3 scripts/faults/load.py --base "$base" "$@"
