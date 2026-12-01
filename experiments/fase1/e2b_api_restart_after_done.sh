#!/usr/bin/env bash
# E2b (F8 sobre storm-api): reinicio de la API cuando el job YA TERMINO en el worker y NADIE lo consulto.
# Es el analogo controlado de los 10 artefactos huerfanos de la BD de desarrollo.
# IMPORTANTE: cierra el frontend y cualquier cliente que consulte la API: una consulta sincroniza el job
# y estropea el experimento. Este script NO consulta el job hasta despues del reinicio.
# Uso: bash experiments/fase1/e2b_api_restart_after_done.sh
set -u
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster
new_run e2b

DS=$(register_dataset auto-e2b auto-mpg/auto-mpg.csv)
JOB=$(create_job "$DS" linear_regression mpg)
EXEC=$(exec_id "$JOB")
log "dataset=$DS job=$JOB execution_id=$EXEC"

# Esperar a que el artefacto exista en disco, SIN consultar el estado del job.
T0=$(date +%s.%N)
for i in $(seq 1 120); do
  [ -f "artifacts/models/$JOB/model.joblib" ] && break
  sleep 1
done
[ -f "artifacts/models/$JOB/model.joblib" ] || { log "ABORTA: el artefacto no aparecio en 120 s"; exit 1; }
log "artefacto escrito a los $(elapsed "$T0") s del envio"
STATE=$(wait_ray_finished "$EXEC" 120) || {
  log "ABORTA: Ray no confirmó FINISHED: $STATE"
  exit 1
}
log "Ray confirma: $STATE"
log "BD sin sincronizar: $(db_job_row "$JOB")"

log "RESTART storm-api (UTC $(tsu))"
docker restart storm-api >> "$LOG" 2>&1
wait_api 90 || { log "ABORTA: la API no volvio"; exit 1; }
log "API de vuelta"

log "primera consulta del job: $(job_line "$JOB")"
log "BD tras la consulta: $(db_job_row "$JOB")"
log "Ray tras el reinicio: $(ray_task_state "$EXEC")"
NAME=$(dataset_name "$DS")
log "modelos de ${NAME}-linear_regression: $(models_of "${NAME}-linear_regression")"
artifact_report "$JOB" | tee -a "$LOG"

# Consecuencia: para recuperar el resultado hay que reenviar el job, y el trabajo se duplica.
J2=$(create_job "$DS" linear_regression mpg)
log "reenvio: job=$J2"
wait_terminal "$J2" 120 2 "J2" || {
  log "ABORTA: timeout esperando reenvio"
  exit 1
}
log "modelos tras el reenvio: $(models_of "${NAME}-linear_regression")"
artifact_report "$J2" | tee -a "$LOG"
log "FIN. Evidencia en $RUN"