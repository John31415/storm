#!/usr/bin/env bash
# Elimina los contenedores del clúster STORM de la Fase 2. NO borra la imagen, la red ni los
# volúmenes (el estado de cada nodo), salvo que se pida.
# Uso: bash scripts/cluster_down.sh [--volumes]
#   --volumes   borra también los volúmenes de datos: se pierde el WAL de meta y todo el estado.
#   DRY_RUN=1   imprime los comandos docker sin ejecutarlos
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
source scripts/cluster_env.sh

for n in "${NODES[@]}"; do
  dq rm -f "$(ctr_name "$n")" || true
  echo "  $n eliminado"
done
if [ "${1:-}" = "--volumes" ]; then
  for n in "${NODES[@]}"; do dq volume rm "$(vol_name "$n")" || true; done
  log "Volúmenes de datos eliminados"
fi
[ -n "${DRY_RUN:-}" ] && exit 0
echo "Contenedores restantes de STORM:"
docker ps -a --filter "name=storm-n" --format '{{.Names}}\t{{.Status}}' || true