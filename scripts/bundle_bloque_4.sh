#!/usr/bin/env bash
# Empaqueta el código que necesita el chat del Bloque 4. Uso: bash scripts/bundle_bloque_4.sh
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
OUT=bloque4_codigo.tar.gz
git ls-files \
  'internal/meta/*.go' 'internal/worker/*.go' 'internal/raft/types.go' \
  'cmd/meta/*.go' 'cmd/store/*.go' 'cmd/worker/*.go' \
  'internal/proto/*.go' 'internal/httpx/*.go' 'internal/config/*.go' 'internal/clock/*.go' \
  'internal/simnet/*.go' 'internal/logx/*.go' 'internal/service/*.go' 'internal/nodeinit/*.go' \
  'src/storm/worker/*.py' 'scripts/cluster_env.sh' 'scripts/cluster_up.sh' 'scripts/cluster_fresh.sh' \
  'scripts/faults/lib.sh' 'scripts/smoke_worker.py' 'scripts/experiments/worker_experiments.py' 'Dockerfile' \
  | tar czf "$OUT" --files-from=-
echo "$OUT: $(tar tzf "$OUT" | wc -l) archivos, $(du -h "$OUT" | cut -f1)"
