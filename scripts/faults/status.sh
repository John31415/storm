#!/usr/bin/env bash
# Estado de los 5 nodos: contenedor, redes y salud de sus procesos.
# Uso: bash scripts/faults/status.sh
source "$(dirname "$0")/lib.sh"
for n in "${NODES[@]}"; do
  id=$(docker inspect -f "{{.Id}}" "$(ctr_name "$n")" 2>/dev/null || true)
  [ -n "$id" ] || { echo "$n: no existe"; continue; }
  state=$(docker inspect -f '{{.State.Status}}' "$id")
  echo "$n: $state | redes: $(nets_of "$id")"
  if [ "$state" = "running" ]; then
    docker exec "$(ctr_name "$n")" storm-nodeinit healthcheck 2>&1 | sed 's/^/    /' || true
  fi
done
