#!/usr/bin/env bash
# Ejecuta toda la campaña de la Fase 1 en orden, recreando el cluster entre grupos:
#   cluster nuevo -> E0, E3  |  cluster nuevo -> E2, E2b, E2c  |  cluster nuevo -> E1
# Cada experimento escribe en experiments/fase1/<experimento>/<fecha-hora>/. Dura ~20 minutos.
# ANTES: haz commit de PREDICCIONES.md, cierra el frontend y no uses el equipo para nada pesado.
# Uso: bash experiments/fase1/run_all.sh
set -o pipefail
set -u
cd "$(git rev-parse --show-toplevel)" || exit 1
D=experiments/fase1
mkdir -p "$D/run_all"
LOGF="$D/run_all/$(date +%Y%m%d-%H%M%S).log"

step() { echo "[$(date +%T)] $*" | tee -a "$LOGF"; }
run() {
  step "== $1"
  if ! bash "$D/$1" 2>&1 | tee -a "$LOGF"; then
    step "ERROR: $1 fallo. Campaña interrumpida."
    exit 1
  fi
}
up()   { step "== cluster_up"; bash scripts/cluster_up.sh >> "$LOGF" 2>&1 || { step "cluster_up fallo"; exit 1; }; }

up
run e0_baseline.sh
run e3_concurrency.sh
up
run e2_api_restart_inflight.sh
run e2b_api_restart_after_done.sh
# run e2c_api_kill_inflight.sh
up
run e1_worker_crash.sh
step "FIN de la campana. Registro en $LOGF"