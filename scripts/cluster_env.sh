# Definiciones COMPARTIDAS del clúster STORM (Fase 2). Se hace `source` desde cluster_up.sh,
# cluster_down.sh y (en el siguiente paso de la migración) scripts/faults/lib.sh.
# Sin docker compose: el profesor lo prohíbe; todo se hace con `docker run` y `docker network`.
#
# Un solo sitio define cómo se llaman los contenedores, los volúmenes y los puertos, para que
# los scripts de fallo y los de experimentos no tengan que adivinarlo.

STORM_NET="${STORM_NET:-storm-net}"
STORM_IMAGE="${STORM_IMAGE:-storm:native}"
NODES=(n1 n2 n3 n4 n5)

# Nombre del contenedor de un nodo. Se conserva `storm-<nodo>-1` (el que daba compose) para no
# romper nada que ya lo use.
ctr_name() { echo "storm-$1-1"; }
# Volumen de datos de un nodo (WAL de meta, estado de la API). Se conserva el nombre que ya existía.
vol_name() { echo "storm_$1-data"; }
# Puertos publicados en el host: API en 800N, meta en 900N (diagnóstico y experimentos).
api_port()  { echo $((8000 + ${1#n})); }
meta_port() { echo $((9000 + ${1#n})); }

# "n1=n1:7001,n2=n2:7001,..." para el puerto de un proceso.
peers_for() {
  local port="$1" out="" n
  for n in "${NODES[@]}"; do out+="${out:+,}$n=$n:$port"; done
  echo "$out"
}

# Temporizadores de Raft que se dejan pasar al contenedor SOLO si están definidos en el entorno.
META_TIMER_VARS=(STORM_META_HEARTBEAT_MS STORM_META_ELECTION_MIN_MS STORM_META_ELECTION_MAX_MS
                 STORM_META_RPC_TIMEOUT_MS STORM_META_PROPOSE_TIMEOUT_MS STORM_META_READ_TIMEOUT_MS)

# Parámetros de workers y scheduling (docs/WORKERS.md §6). Se pasan SIEMPRE a los 5 nodos, para que
# todas las réplicas de meta coincidan aunque el código cambie sus defaults. Se pueden sobrescribir
# exportando la variable antes de cluster_up.sh. Formato: NOMBRE=valor por defecto.
FIXED_VARS=(STORM_WORKER_HEARTBEAT_MS=1000 STORM_WORKER_SELF_LEASE_MS=5000 STORM_WORKER_CLAIM_MS=500
            STORM_WORKER_SLOTS=1 STORM_META_LEASE_MS=7000 STORM_META_SCHED_TICK_MS=200
            STORM_STORE_TRANSFER_TIMEOUT_MS=60000 STORM_STORE_RF=3 STORM_STORE_UPLOAD_DEADLINE_MS=30000 STORM_STORE_RETRY_MS=500 STORM_META_MIN_REPLICAS=3 STORM_META_MAX_ATTEMPTS=3 STORM_META_MAX_QUEUE=16 STORM_META_RETIRE_MS=300000
            STORM_API_META_TIMEOUT_MS=1000 STORM_API_META_DEADLINE_MS=5000 STORM_API_META_MAX_WAITERS=16
            STORM_API_ACTIVE_TTL_MS=1000 STORM_API_ACTIVE_STALE_MAX_MS=30000
            STORM_API_PRELOAD_ML=1)

# DRY_RUN=1 imprime los comandos docker en vez de ejecutarlos (para revisar o probar sin Docker).
d() {
  if [ -n "${DRY_RUN:-}" ]; then { printf 'docker'; printf ' %q' "$@"; echo; } >&2; else docker "$@"; fi
}
# dq: como d, pero silencioso al ejecutar de verdad (en DRY_RUN sí muestra el comando).
dq() { if [ -n "${DRY_RUN:-}" ]; then d "$@"; else docker "$@" >/dev/null 2>&1; fi; }
log() { echo "[$(date +%T)] $*"; }