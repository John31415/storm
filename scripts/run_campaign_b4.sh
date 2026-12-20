#!/usr/bin/env bash
# Campaña del Bloque 4: un clúster LIMPIO por escenario; a consola solo los bloques `== resumen`.
# Uso: bash scripts/run_campaign_b4.sh [escenarios...]    (por defecto: r0 r1 r2 r3 r4 r5 r6 r6b r7 r7b)
# Las predicciones R0..R7 están en docs/EXPERIMENTOS_BLOQUE_4.md y NO se modifican aquí.
set -uo pipefail
cd "$(git rev-parse --show-toplevel)"
mkdir -p experiments/fase2/store
LOG="experiments/fase2/store/run-$(date -u +%Y%m%dT%H%M%SZ).log"
declare -A N=([r0]=2 [r1]=5 [r2]=5 [r3]=3 [r4]=3 [r5]=5 [r6]=3 [r6b]=1 [r7]=5 [r7b]=5)
for s in "${@:-r0 r1 r2 r3 r4 r5 r6 r6b r7 r7b}"; do
  for sc in $s; do
    echo "######## $sc ($(date +%T))" | tee -a "$LOG"
    bash scripts/cluster_fresh.sh 2>&1 | tee -a "$LOG" | tail -1
    python3 scripts/experiments/store_experiments.py "$sc" --n "${N[$sc]:-3}" 2>&1 | tee -a "$LOG" | grep -E '^(==|   )'
  done
done
echo "log completo: $LOG"
