#!/usr/bin/env bash
# Campaña del Bloque 3: un clúster LIMPIO por escenario; a consola solo los bloques `== resumen`.
# Uso: bash scripts/run_campaign_b3.sh [escenarios...]    (por defecto: p1 p2 p3 p8 p7 f16)
# Las predicciones P1..P8 están en docs/WORKERS.md §10 y NO se modifican aquí.
set -uo pipefail
cd "$(git rev-parse --show-toplevel)"
mkdir -p experiments/fase2/workers
LOG="experiments/fase2/workers/run-$(date -u +%Y%m%dT%H%M%SZ).log"
declare -A N=([p1]=5 [p2]=3 [p3]=3 [p8]=3 [p7]=3 [f16]=1)
for s in "${@:-p1 p2 p3 p8 p7 f16}"; do
  for sc in $s; do
    echo "######## $sc ($(date +%T))" | tee -a "$LOG"
    bash scripts/cluster_fresh.sh 2>&1 | tee -a "$LOG" | tail -1
    python3 scripts/experiments/worker_experiments.py "$sc" --n "${N[$sc]:-3}" 2>&1 | tee -a "$LOG" | grep -E '^(==|   )'
  done
done
echo "log completo: $LOG"
