#!/usr/bin/env bash
# E3 (workload concurrente con saturacion): 8 jobs tfidf_logreg en rafaga sobre 4 CPU.
# Uso: bash experiments/fase1/e3_concurrency.sh
set -u
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster
new_run e3

snap_nodes antes
snap_status antes

DS=$(register_dataset news-e3 ag-news/ag-news-train.jsonl)
log "dataset=$DS"

counts() {
  curl -s "$API/jobs" | python3 -c "
import sys, json, collections
js = [j for j in json.load(sys.stdin) if j['dataset_id'] == '$DS']
print(dict(collections.Counter(j['status'] for j in js)))" 2>/dev/null
}

T0=$(date +%s.%N)
log "envio de 8 jobs (UTC $(tsu))"
for i in $(seq 1 8); do
  J=$(create_job "$DS" tfidf_logreg label)
  E=$(exec_id "$J")
  echo "$J $E" >> "$RUN/jobs.txt"
done
log "8 jobs enviados en $(elapsed "$T0") s"

sleep 6
snap_status saturado      # debe mostrar 4.0/4.0 CPU en uso
echo "t_s estados" > "$RUN/sondeo.txt"
S0=$(date +%s)
DONE=0
while true; do
  S=$(counts)
  T=$(elapsed "$T0")
  echo "$T $S" >> "$RUN/sondeo.txt"
  log "+${T}s $S"
  if [ -n "$S" ] && ! echo "$S" | grep -qE "PENDING|RUNNING"; then
    DONE=1
    break
  fi
  if [ $(( $(date +%s) - S0 )) -ge 300 ]; then log "TIMEOUT 300 s"; break; fi
  sleep 2
done
[ "$DONE" = "1" ] || {
  log "ABORTA: timeout esperando los 8 jobs"
  exit 1
}
T_TOTAL=$(elapsed "$T0")
log "todos terminados a los $T_TOTAL s del primer envio"

# Guardar los eventos temporales individuales de las ocho tareas.
while read -r J E; do
  ray_task_dump "$E" "$RUN/ray_task_${J}.json"
  {
    echo "=== job=$J execution=$E ==="
    task_events "$RUN/ray_task_${J}.json"
  } >> "$RUN/task_events.txt"
done < "$RUN/jobs.txt"

curl -s "$API/jobs" | python3 -c "
import sys, json, collections
js = [j for j in json.load(sys.stdin) if j['dataset_id'] == '$DS']
for j in sorted(js, key=lambda j: j['created_at']):
    m = j.get('metrics') or {}
    print(j['id'], j['status'], m.get('worker'), j['created_at'], j['finished_at'])
print('reparto:', dict(collections.Counter((j.get('metrics') or {}).get('worker') for j in js)))" | tee "$RUN/resultados.txt" | tee -a "$LOG"

snap_nodes despues
snap_status despues
echo "total_s=$T_TOTAL" | tee "$RUN/resumen.txt"
log "FIN. Evidencia en $RUN"