#!/usr/bin/env bash
# Empaqueta lo que necesita el chat del Bloque 5: el código Python de la API, sus tests y los ficheros Go
# que fijan el contrato (cliente de meta, cliente de réplicas, rutas de store y de meta).
# Uso: bash scripts/bundle_bloque_5.sh   →  bloque5_codigo.tar.gz en la raíz del repo
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
OUT=bloque5_codigo.tar.gz
files=$(git ls-files \
  'src' 'tests' pyproject.toml README.md Dockerfile go.mod \
  'internal/worker/httpmeta.go' 'internal/blobclient/client.go' 'internal/blobclient/settings.go' \
  'internal/store/server.go' 'internal/meta/server.go' 'internal/meta/worker_server.go' \
  'internal/meta/entities.go' 'internal/meta/errors.go' 'internal/meta/replicas.go' \
  'cmd/blobctl/main.go' 'scripts/cluster_env.sh' 'scripts/cluster_up.sh' 'scripts/smoke_worker.py' \
  'scripts/faults/lib.sh' 'scripts/experiments/store_experiments.py' | grep -v -e '__pycache__' -e '\.pyc$')
echo "$files" | wc -l | xargs echo "ficheros:"
tar czf "$OUT" $files
ls -l "$OUT"
