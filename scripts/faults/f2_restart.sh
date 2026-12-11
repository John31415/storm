#!/usr/bin/env bash
# F2 — Crash and restart.  Mata el proceso (o el nodo), espera y lo vuelve a arrancar.
# Uso: bash scripts/faults/f2_restart.sh <nodo>[:<proceso>] [--after SEGUNDOS]   (por defecto 5)
# Imprime cuánto tardó el nodo/proceso en volver a responder /healthz.
source "$(dirname "$0")/lib.sh"
covers "F2 (Crash and restart; incluye el trigger de F1)"
[ $# -ge 1 ] || die "uso: f2_restart.sh <nodo>[:<proceso>] [--after SEGUNDOS]"
target="$1"; shift
after=5
if [ "${1:-}" = "--after" ]; then after="${2:?falta el valor de --after}"; fi
parse_target "$target"
kill_target || log "AVISO: $target ya estaba caído; se omite el kill y se continúa con el arranque"
log "Esperando ${after}s con el fallo activo"
sleep "$after"
start_target
if secs=$(wait_healthy "$NODE" "$PROC" 120); then
  log "RECUPERADO: ${target} respondió /healthz ${secs}s después del arranque"
else
  show_health "$NODE"
  die "${target} no volvió a responder en 120s"
fi
show_health "$NODE"
