#!/usr/bin/env bash
# Detiene y elimina los contenedores de STORM (API -> workers -> head).
# No borra la imagen, la BD, los artefactos ni los datasets.
# Uso: bash scripts/cluster_down.sh
for c in storm-api storm-worker-1 storm-worker-2 storm-head; do
  if docker rm -f "$c" >/dev/null 2>&1; then echo "eliminado: $c"; fi
done
docker ps -a --filter name=storm- --format 'table {{.Names}}\t{{.Status}}'