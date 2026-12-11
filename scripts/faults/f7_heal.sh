#!/usr/bin/env bash
# F7 — Heal and reconcile (la parte de «heal»; la reconciliación la observa la campaña del Bloque 6).
# Deshace TODO lo inyectado por f3/f4/f5/f6: reconecta nodos a la red del clúster, borra las
# redes de partición, quita pérdida/retraso, descongela y restaura la CPU. No reinicia procesos
# caídos (para eso: f2_restart.sh) ni reentrega nada perdido.
# Uso: bash scripts/faults/f7_heal.sh
source "$(dirname "$0")/lib.sh"
covers "F7 (Heal and reconcile: reparación de la comunicación)"
trigger "heal"
for n in "${NODES[@]}"; do
  id=$(docker compose ps -a -q "$n" 2>/dev/null || true)
  [ -n "$id" ] || continue
  docker unpause "$id" >/dev/null 2>&1 || true
  if [ "$(docker inspect -f '{{.State.Running}}' "$id")" != "true" ]; then
    log "$n está parado (no se reinicia aquí; usa f2_restart.sh)"; continue
  fi
  docker update --cpus=2 "$id" >/dev/null
  current=" $(nets_of "$id")"
  if [[ "$current" != *" $NET "* ]]; then
    docker network connect --alias "$n" "$NET" "$id"
    log "$n reconectado a $NET"
  fi
  for part in storm-partA storm-partB; do
    if [[ "$current" == *" $part "* ]]; then docker network disconnect "$part" "$id"; fi
  done
  if docker image inspect "$NETEM_IMAGE" >/dev/null 2>&1; then netem_clear "$n"; fi
done
docker network rm storm-partA storm-partB >/dev/null 2>&1 || true
log "Comunicación restablecida"
for n in "${NODES[@]}"; do
  if health_ok "$n"; then echo "  $n: sano"; else echo "  $n: con procesos caídos"; fi
done
