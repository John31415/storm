#!/usr/bin/env bash
# E1 (F1): crash de un worker (docker kill = SIGKILL del contenedor) con un job en ejecucion, y recuperacion.
# Mide: kill -> fallo del job visto por STORM; kill -> nodo DEAD en Ray; restart -> worker de vuelta.
# Deja un nodo DEAD mas en Ray: ejecutalo el ULTIMO, o recrea el cluster despues.
# IMPORTANTE: cierra el frontend y cualquier cliente que consulte la API.
# Uso: bash experiments/fase1/e1_worker_crash.sh
set -u
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster
new_run e1

snap_nodes antes
snap_status antes
snap_workers_api antes

DS=$(register_dataset digits-e1 digit-recognizer/digit-recognizer-train.csv)
JOB=$(create_job "$DS" mlp label)
EXEC=$(exec_id "$JOB")
log "dataset=$DS job=$JOB execution_id=$EXEC"

# La victima es el worker que ejecuta la tarea.
NODE=$(wait_ray_running "$EXEC" 60)
[ -n "$NODE" ] || { log "ABORTA: la tarea no llego a RUNNING en Ray"; exit 1; }
VICTIM=$(node_host "$NODE")
[ -n "$VICTIM" ] || { log "ABORTA: no se encontro el contenedor del nodo $NODE"; exit 1; }
log "tarea RUNNING en node=$NODE contenedor=$VICTIM"
sleep 5

# --- Fallo ---------------------------------------------------------------------------
T0=$(date +%s.%N)
KILL_MS=$(date +%s%3N)
echo "$KILL_MS" > "$RUN/kill_epoch_ms.txt"
log "KILL $VICTIM (UTC $(tsu), epoch_ms=$KILL_MS)"
docker kill "$VICTIM" >> "$LOG" 2>&1

# --- Lo que ve el cliente --------------------------------------------------------------
S0=$(date +%s)
T_JOB=""
while true; do
  T=$(elapsed "$T0")
  R=$(job_line "$JOB")
  log "+${T}s job: $R"
  case "$R" in SUCCEEDED*|FAILED*) T_JOB=$T; break;; esac
  if [ $(( $(date +%s) - S0 )) -ge 180 ]; then log "TIMEOUT 180 s"; break; fi
  sleep 1
done
snap_nodes tras_kill
snap_status tras_kill
snap_workers_api tras_kill
job_json "$JOB" | python3 -m json.tool > "$RUN/job_final.json"
NAME=$(dataset_name "$DS")
log "modelos de ${NAME}-mlp: $(models_of "${NAME}-mlp")"
ray_task_dump "$EXEC" "$RUN/ray_task.json"
log "ray task: $(task_events "$RUN/ray_task.json")"
artifact_report "$JOB" | tee -a "$LOG"

# --- Membresia: cuanto tarda Ray en dar por muerto el nodo -----------------------------------
log "vigilando la membresia hasta que Ray marque DEAD el nodo $NODE (max 120 s)"
echo "t_s estado_en_ray workers_ALIVE_en_GET_workers" > "$RUN/membresia.txt"
DEAD_AT=""
while true; do
  T=$(elapsed "$T0")
  VS=$(victim_state "$NODE")
  AA=$(api_alive_count)
  echo "$T $VS $AA" >> "$RUN/membresia.txt"
  log "+${T}s ray[$VICTIM]=$VS GET_workers_ALIVE=$AA"
  if [ "$VS" = "DEAD" ]; then DEAD_AT=$T; break; fi
  if awk -v t="$T" 'BEGIN{exit !(t > 120)}'; then log "el nodo no se marco DEAD en 120 s"; break; fi
  sleep 2
done
snap_nodes tras_dead
snap_status tras_dead
docker exec storm-head sh -c "grep -h '${NODE:0:12}' /tmp/ray/session_latest/logs/gcs_server.out | tail -40" > "$RUN/gcs_victima.txt" 2>&1

# --- Recuperacion --------------------------------------------------------------------------------
log "RESTART $VICTIM (UTC $(tsu))"
T1=$(date +%s.%N)
docker start "$VICTIM" >> "$LOG" 2>&1
for i in $(seq 1 90); do
  [ "$(alive_workers)" = "2" ] && break
  sleep 1
done
T_REJOIN=$(elapsed "$T1")
log "workers vivos: $(alive_workers) a los $T_REJOIN s del restart"

J2=$(create_job "$DS" mlp label)
log "job de recuperacion=$J2"
wait_terminal "$J2" 240 2 "J2" || {
  log "ABORTA: timeout esperando recuperacion"
  exit 1
}
job_json "$J2" | python3 -m json.tool > "$RUN/job_recuperacion.json"
snap_nodes final
snap_status final
snap_workers_api final

{
  echo "victima=$VICTIM"
  echo "kill_a_job_FAILED_visto_s=${T_JOB:-no_alcanzado}"
  echo "kill_a_nodo_DEAD_s=${DEAD_AT:-no_alcanzado}"
  echo "restart_a_2_workers_s=$T_REJOIN"
  echo "J2=$(job_line "$J2")"
} | tee "$RUN/resumen.txt"
log "FIN. Evidencia en $RUN"