#!/usr/bin/env bash
# Elimina los contenedores del clúster STORM. Conserva volúmenes, imagen y datasets.
# Con --volumes borra también el estado de los 5 nodos (operación destructiva).
# Uso: bash scripts/cluster_down.sh [--volumes]
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
if [ "${1:-}" = "--volumes" ]; then
  docker compose down --remove-orphans --volumes
else
  docker compose down --remove-orphans
fi
docker ps -a --filter name=storm- --format 'table {{.Names}}\t{{.Status}}'
