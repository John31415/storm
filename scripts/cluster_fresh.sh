#!/usr/bin/env bash
# Clúster LIMPIO para un experimento: baja, borra los volúmenes de estado de meta (storm_nX-data),
# sube y espera a que los 5 workers estén ALIVE. No toca experiments/ ni datasets/.
# Uso: bash scripts/cluster_fresh.sh
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
bash scripts/cluster_down.sh >/dev/null 2>&1 || true
for n in 1 2 3 4 5; do docker volume rm -f "storm_n${n}-data" >/dev/null 2>&1 || true; done
bash scripts/cluster_up.sh >/dev/null 2>&1
python3 scripts/smoke_worker.py --wait-workers 5
