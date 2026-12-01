#!/usr/bin/env bash
# E2c (F1 sobre storm-api): cierre BRUSCO de la API (docker kill = SIGKILL) con un job en ejecucion.
# Pregunta: sin cierre ordenado, Ray mata la tarea igualmente? cuando?
# IMPORTANTE: cierra el frontend y cualquier cliente que consulte la API.
# Uso: bash experiments/fase1/e2c_api_kill_inflight.sh
set -u
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster
new_run e2c

snap_ray_jobs antes
DS=$(register_dataset digits-e2c digit-recognizer/digit-recognizer-train.csv)
JOB=$(create_job "$DS" mlp label)
EXEC=$(exec_id "$JOB")
log "dataset=$DS job=$JOB execution_id=$EXEC"

NODE=$(wait_ray_running "$EXEC" 60)
[ -n "$NODE" ] || { log "ABORTA: la tarea no llego a RUNNING en Ray"; exit 1; }
log "tarea RUNNING en node=$NODE ($(node_host "$NODE"))"
sleep 5
log "BD antes del kill, sin sincronizar: $(db_job_row "$JOB")"

T0=$(date +%s.%N)
log "KILL storm-api con SIGKILL (UTC $(tsu))"
docker kill storm-api >> "$LOG" 2>&1

# Vigilar la tarea en Ray (State API del head) hasta que deje de estar RUNNING.
S0=$(date +%s)
ST=""
while true; do
  ST=$(ray_task_state "$EXEC")
  log "+$(elapsed "$T0")s ray task: $ST"
  case "$ST" in RUNNING*|"") ;; *) break;; esac
  if [ $(( $(date +%s) - S0 )) -ge 150 ]; then log "TIMEOUT 150 s: la tarea sigue RUNNING"; break; fi
  sleep 2
done
T_STATE=$(elapsed "$T0")
log "la tarea dejo de estar RUNNING a los $T_STATE s del kill: $ST"

sleep 30
artifact_report "$JOB" | tee -a "$LOG"
ray_task_dump "$EXEC" "$RUN/ray_task_final.json"
log "ray task final: $(task_events "$RUN/ray_task_final.json")"
snap_ray_jobs tras_kill

log "docker start storm-api"
docker start storm-api >> "$LOG" 2>&1
wait_api 90 || { log "ABORTA: la API no volvio"; exit 1; }
log "primera consulta del job: $(job_line "$JOB")"
log "BD tras la consulta: $(db_job_row "$JOB")"
NAME=$(dataset_name "$DS")
log "modelos de ${NAME}-mlp: $(models_of "${NAME}-mlp")"
snap_ray_jobs despues
echo "kill_a_tarea_no_RUNNING_s=$T_STATE estado=$ST" | tee "$RUN/resumen.txt"
log "FIN. Evidencia en $RUN"