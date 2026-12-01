#!/usr/bin/env bash
# Funciones comunes de los experimentos de la Fase 1.
# Se carga desde cada experimento con:
#     source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
# No se ejecuta directamente. Todo se ejecuta desde la raiz del repo (lo hace este fichero).

cd "$(git rev-parse --show-toplevel)" || exit 1
API="${API:-http://127.0.0.1:8000}"
FASE_DIR=experiments/fase1
: "${LOG:=/dev/null}"

# ---------------------------------------------------------------- utilidades
ts()      { date +%T.%3N; }                       # hora local
tsu()     { date -u +%T.%3N; }                    # hora UTC (los eventos de Ray van en UTC)
elapsed() { python3 -c "print(round($(date +%s.%N) - $1, 1))"; }   # segundos desde $1 (date +%s.%N)
log()     { echo "$(ts) $*" | tee -a "$LOG"; }
jget()    { python3 -c "import sys,json; print(json.load(sys.stdin)['$1'])"; }

# ------------------------------------------------------------ cluster y runs
alive_workers() {
  docker exec storm-head ray list nodes --format json 2>/dev/null | python3 -c "
import sys, json
print(sum(1 for n in json.load(sys.stdin) if n['state'] == 'ALIVE' and not n['is_head_node']))" 2>/dev/null || echo 0
}
api_code() { curl -s -m 3 -o /dev/null -w '%{http_code}' "$API/workers" || true; }
wait_api() { local i; for i in $(seq 1 "${1:-60}"); do [ "$(api_code)" = "200" ] && return 0; sleep 1; done; return 1; }

require_cluster() {
  local n
  n=$(alive_workers)
  [ "$n" = "2" ] || { echo "ABORTA: se esperaban 2 workers vivos y hay $n. Ejecuta: bash scripts/cluster_up.sh"; exit 1; }
  [ "$(api_code)" = "200" ] || { echo "ABORTA: la API no responde en $API"; exit 1; }
}

write_meta() {
  local pc
  pc=$(git log -1 --format='%h %ci' -- "$FASE_DIR/PREDICCIONES.md" 2>/dev/null)
  {
    echo "experimento: $EXP"
    echo "fecha: $(date -Is)"
    echo "git: $(git rev-parse --short HEAD), $(git status --short | wc -l) ficheros sin commitear"
    echo "predicciones: ${pc:-SIN COMMITEAR (haz commit de PREDICCIONES.md ANTES de ejecutar)}"
    git diff --quiet -- "$FASE_DIR/PREDICCIONES.md" || echo "AVISO: PREDICCIONES.md tiene cambios sin commitear"
    echo "host: $(uname -sr), $(nproc) CPU, $(free -h | awk '/^Mem/{print $2}') RAM"
    docker --version
    docker images storm --format 'imagen {{.Repository}}:{{.Tag}} id={{.ID}}'
    for c in storm-head storm-worker-1 storm-worker-2 storm-api; do
      docker inspect "$c" --format '{{.Name}} nanocpus={{.HostConfig.NanoCpus}} mem={{.HostConfig.Memory}} shm={{.HostConfig.ShmSize}} iniciado={{.State.StartedAt}}' 2>/dev/null || echo "$c: no existe"
    done
    docker exec storm-head python -c "import ray, sys; print('ray', ray.__version__, 'python', sys.version.split()[0])" 2>/dev/null
  } > "$RUN/meta.txt" 2>&1
}

# new_run <experimento>: crea experiments/fase1/<experimento>/<fecha-hora>/ y fija RUN, LOG y EXP
new_run() {
  EXP=$1
  RUN="$FASE_DIR/$EXP/$(date +%Y%m%d-%H%M%S)"
  mkdir -p "$RUN"
  LOG="$RUN/run.log"
  : > "$LOG"
  write_meta
  log "experimento $EXP. Evidencia en $RUN"
}

# ------------------------------------------------------------- instantaneas
snap_nodes()       { docker exec storm-head ray list nodes --format json > "$RUN/nodes_$1.json" 2>&1; }
snap_ray_jobs()    { docker exec storm-head ray list jobs --format json > "$RUN/ray_jobs_$1.json" 2>&1; }
snap_status()      { { echo "# $(ts) ray status ($1)"; docker exec storm-head ray status; } >> "$RUN/ray_status.txt" 2>&1; }
snap_workers_api() { { echo "# $(ts) GET /workers ($1)"; curl -s -m 5 "$API/workers"; echo; } >> "$RUN/api_workers.txt"; }

# ----------------------------------------------------------------- API / jobs
register_dataset() {   # <prefijo> <ruta relativa> -> id (el nombre lleva un sufijo aleatorio)
  curl -s -X POST "$API/datasets" -H 'content-type: application/json' \
    -d "{\"name\":\"$1-$RANDOM\",\"path\":\"$2\"}" | jget id
}
dataset_name() { curl -s "$API/datasets/$1" | jget name; }
create_job() {         # <dataset_id> <algoritmo> <target|-> -> id
  local body
  if [ "$3" = "-" ]; then
    body="{\"dataset_id\":\"$1\",\"algorithm\":\"$2\"}"
  else
    body="{\"dataset_id\":\"$1\",\"algorithm\":\"$2\",\"target\":\"$3\"}"
  fi
  curl -s -X POST "$API/jobs" -H 'content-type: application/json' -d "$body" | jget id
}
job_json() { curl -s -m 10 "$API/jobs/$1"; }
job_line() {           # estado | worker | error (GET /jobs/{id}: SINCRONIZA el job)
  job_json "$1" | python3 -c "import sys,json; j=json.load(sys.stdin); m=j.get('metrics') or {}; print(j['status'], '|', m.get('worker') or '', '|', (j.get('error') or '')[:100])"
}
models_of() { curl -s "$API/models?name=$1"; }

# Lee la fila del job directamente de la BD, SIN sincronizar (solo lectura).
db_job_row() {
  docker exec storm-api python -c "import sqlite3; r=sqlite3.connect('file:/data/db/storm.db?mode=ro', uri=True).execute('select status, started_at, finished_at, error, model_id from jobs where id=?', ('$1',)).fetchone(); print(r[0], '|', r[1], '|', r[2], '|', (r[3] or '')[:100], '|', r[4])"
}
exec_id() {            # execution_id interno del job (no sale por la API)
  docker exec storm-api python -c "import sqlite3; print(sqlite3.connect('file:/data/db/storm.db?mode=ro', uri=True).execute('select execution_id from jobs where id=?', ('$1',)).fetchone()[0])"
}

wait_terminal() {      # <job_id> <timeout_s> <intervalo_s> [etiqueta]: sondea hasta SUCCEEDED o FAILED
  local job=$1 timeout=$2 step=$3 tag=${4:-job} t0 line
  t0=$(date +%s)
  while true; do
    line=$(job_line "$job")
    log "$tag +$(( $(date +%s) - t0 ))s $line"
    case "$line" in SUCCEEDED*|FAILED*) return 0;; esac
    if [ $(( $(date +%s) - t0 )) -ge "$timeout" ]; then log "$tag TIMEOUT ${timeout}s"; return 1; fi
    sleep "$step"
  done
}

# ------------------------------------------------------------- estado en Ray
ray_task_state() {     # <execution_id> -> "ESTADO error_type"
  docker exec storm-head ray list tasks --filter "name=$1" --format json 2>/dev/null | python3 -c "
import sys, json
d = json.load(sys.stdin)
print((d[0]['state'] + ' ' + str(d[0].get('error_type'))) if d else 'DESCONOCIDO')" 2>/dev/null
}
ray_task_node() {      # <execution_id> <estado> -> node_id si la tarea esta en ese estado
  docker exec storm-head ray list tasks --filter "name=$1" --filter "state=$2" --format json 2>/dev/null | python3 -c "
import sys, json
d = json.load(sys.stdin)
print(d[0]['node_id'] if d else '')" 2>/dev/null
}
wait_ray_running() {   # <execution_id> <timeout_s> -> node_id (vacio si no llega a RUNNING)
  local n="" i
  for i in $(seq 1 "$2"); do
    n=$(ray_task_node "$1" RUNNING)
    [ -n "$n" ] && break
    sleep 1
  done
  echo "$n"
}
node_host() {          # <node_id> -> hostname (= nombre del contenedor)
  docker exec storm-head ray list nodes --format json | python3 -c "
import sys, json
n = [x for x in json.load(sys.stdin) if x['node_id'] == '$1']
print(n[0]['node_ip'] if n else '')"
}
victim_state() {       # <node_id> -> ALIVE o DEAD segun Ray
  docker exec storm-head ray list nodes --format json 2>/dev/null | python3 -c "
import sys, json
n = [x for x in json.load(sys.stdin) if x['node_id'] == '$1']
print(n[0]['state'] if n else 'NO_ENCONTRADO')" 2>/dev/null
}
api_alive_count() {    # workers ALIVE segun GET /workers
  curl -s -m 5 "$API/workers" | python3 -c "
import sys, json
print(sum(1 for w in json.load(sys.stdin) if w['status'] == 'ALIVE'))" 2>/dev/null
}
ray_task_dump() {      # <execution_id> <fichero>
  docker exec storm-head ray list tasks --filter "name=$1" --detail --format json > "$2" 2>&1
}
task_events() {        # <fichero>: resume estado, error_type y eventos (UTC) de la tarea
  python3 -c "
import json
d = json.load(open('$1'))
for t in d:
    print(t['state'], t.get('error_type'), [(e['state'], e['created_ms']) for e in (t.get('events') or [])])" 2>&1
}

# ------------------------------------------------------------------ artefactos
artifact_report() {
  local dir="artifacts/models/$1"
  echo "--- artefactos del job $1:"
  if [ -d "$dir" ]; then
    ls -la --time-style=full-iso "$dir"
    echo "--- ficheros adicionales:"
    find "$dir" -maxdepth 1 -type f ! -name model.joblib
  else
    echo "DIRECTORIO_INEXISTENTE"
  fi
  echo "(fin)"
}

wait_ray_finished() {
  local execution_id=$1 timeout=${2:-120} state
  for i in $(seq 1 "$timeout"); do
    state=$(ray_task_state "$execution_id")
    case "$state" in
      FINISHED*) echo "$state"; return 0 ;;
      FAILED*|DESCONOCIDO) echo "$state"; return 1 ;;
    esac
    sleep 1
  done
  echo "TIMEOUT: $state"
  return 1
}