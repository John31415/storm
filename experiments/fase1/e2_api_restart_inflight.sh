#!/usr/bin/env bash
# E2 (F2 sobre storm-api): reinicio ORDENADO de la API (docker restart = SIGTERM) con un job en ejecucion.
# IMPORTANTE: cierra el frontend y cualquier cliente que consulte la API durante el experimento.
# Uso: bash experiments/fase1/e2_api_restart_inflight.sh
set -u
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster
new_run e2

snap_ray_jobs antes
DS=$(register_dataset digits-e2 digit-recognizer/digit-recognizer-train.csv)
JOB=$(create_job "$DS" mlp label)
EXEC=$(exec_id "$JOB")
log "dataset=$DS job=$JOB execution_id=$EXEC"

NODE=$(wait_ray_running "$EXEC" 60)
[ -n "$NODE" ] || { log "ABORTA: la tarea no llego a RUNNING en Ray"; exit 1; }
log "tarea RUNNING en node=$NODE ($(node_host "$NODE"))"
sleep 5
log "BD antes del reinicio, sin sincronizar: $(db_job_row "$JOB")"

log "RESTART storm-api (UTC $(tsu))"
T0=$(date +%s.%N)
docker restart storm-api >> "$LOG" 2>&1
log "docker restart tardo $(elapsed "$T0") s"
wait_api 90 || { log "ABORTA: la API no volvio"; exit 1; }
log "API de vuelta a los $(elapsed "$T0") s"

ray_task_dump "$EXEC" "$RUN/ray_task_tras_reinicio.json"
log "ray task tras el reinicio: $(task_events "$RUN/ray_task_tras_reinicio.json")"
log "primera consulta del job: $(job_line "$JOB")"
log "BD tras la consulta: $(db_job_row "$JOB")"

log "esperando 100 s por si el worker terminara por su cuenta..."
sleep 100
artifact_report "$JOB" | tee -a "$LOG"
NAME=$(dataset_name "$DS")
log "modelos de ${NAME}-mlp: $(models_of "${NAME}-mlp")"
ray_task_dump "$EXEC" "$RUN/ray_task_final.json"
log "ray task final: $(task_events "$RUN/ray_task_final.json")"
snap_ray_jobs despues
log "FIN. Evidencia en $RUN"