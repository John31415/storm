#!/usr/bin/env bash
# Levanta el clúster STORM de 5 nodos (Fase 2) con `docker run`, SIN docker compose.
# NO construye la imagen: solo comprueba que exista. Conserva los volúmenes (estado de cada nodo).
# Para empezar de cero:  bash scripts/cluster_down.sh --volumes
# Uso: bash scripts/cluster_up.sh [--build]
#   --build     construye la imagen antes de arrancar (equivale a scripts/build_image.sh)
#   DRY_RUN=1   imprime los comandos docker sin ejecutarlos
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
source scripts/cluster_env.sh

if [ -z "${DRY_RUN:-}" ]; then
  command -v docker >/dev/null || { echo "ERROR: docker no está instalado"; exit 1; }
fi
[ -d datasets ] || { echo "ERROR: falta la carpeta datasets/ (ver docs/DATASETS.md)"; exit 1; }

if [ "${1:-}" = "--build" ]; then bash scripts/build_image.sh; fi
if [ -z "${DRY_RUN:-}" ]; then
  docker image inspect "$STORM_IMAGE" >/dev/null 2>&1 || {
    echo "ERROR: no existe la imagen $STORM_IMAGE."
    echo "Constrúyela una sola vez con:  bash scripts/build_image.sh   (puede tardar con red lenta)"
    exit 1
  }
fi

if [ ! -f .env ]; then
  log "Creando .env con tokens aleatorios (no se versiona)"
  token() { python3 -c 'import secrets; print(secrets.token_hex(16))'; }
  {
    echo "STORM_TOKEN_CLIENT=$(token)"
    echo "STORM_TOKEN_WORKER=$(token)"
    echo "STORM_TOKEN_NODE=$(token)"
    echo "STORM_NODEINIT_RESTART=never"
  } > .env
  chmod 600 .env
fi
set -a; source .env; set +a
: "${STORM_TOKEN_CLIENT:?define STORM_TOKEN_CLIENT en .env}"
: "${STORM_TOKEN_WORKER:?define STORM_TOKEN_WORKER en .env}"
: "${STORM_TOKEN_NODE:?define STORM_TOKEN_NODE en .env}"

# Red: puede existir ya (la creó la Fase 1 o una ejecución anterior); si no, se crea.
if [ -n "${DRY_RUN:-}" ] || ! docker network inspect "$STORM_NET" >/dev/null 2>&1; then
  log "Creando la red $STORM_NET"
  dq network create "$STORM_NET" || true
fi

log "Eliminando contenedores previos (los volúmenes se conservan)"
for n in "${NODES[@]}"; do dq rm -f "$(ctr_name "$n")" || true; done

log "Arrancando 5 nodos"
for n in "${NODES[@]}"; do
  args=(run -d
    --name "$(ctr_name "$n")" --hostname "$n" --network "$STORM_NET" --network-alias "$n"
    --init --restart no                       # sin reinicio automático: un kill es un fallo real
    --cpus 2 --memory 2560m --memory-swap 2560m   # sin swap: el límite de memoria es real
    --stop-timeout 15
    --health-cmd "storm-nodeinit healthcheck" --health-interval 5s --health-timeout 5s
    --health-retries 3 --health-start-period 20s
    -p "$(api_port "$n"):8000" -p "$(meta_port "$n"):7001"
    -v "$(vol_name "$n"):/data" -v "$PWD/datasets:/seed/datasets:ro"   # solo para sembrar datasets en store (Bloque 4)
    -e "STORM_NODE_ID=$n"
    -e "STORM_META_PEERS=$(peers_for 7001)" -e "STORM_STORE_PEERS=$(peers_for 7002)"
    -e "STORM_TOKEN_CLIENT=$STORM_TOKEN_CLIENT" -e "STORM_TOKEN_WORKER=$STORM_TOKEN_WORKER" -e "STORM_TOKEN_NODE=$STORM_TOKEN_NODE"
    -e "STORM_NODEINIT_RESTART=${STORM_NODEINIT_RESTART:-never}"
    -e STORM_DATA_DIR=/data -e STORM_DATASETS_ROOT=/data/dscache -e STORM_ARTIFACTS_ROOT=/data/artifacts
    -e STORM_DATABASE_URL=sqlite:////data/api/storm.db
    # Bloque 5: el api usa el clúster real. Lee los datasets a registrar de /seed/datasets
    # (NO de STORM_DATASETS_ROOT, que es la caché de datasets del worker) y consulta a sus pares
    # (api :8000) para las estadísticas agregadas.
    -e STORM_API_DATASETS_SOURCE=/seed/datasets
    -e "STORM_API_PEERS=$(peers_for 8000)")
  for v in "${META_TIMER_VARS[@]}"; do
    [ -n "${!v:-}" ] && args+=(-e "$v=${!v}")
  done
  for kv in "${FIXED_VARS[@]}"; do
    k="${kv%%=*}"; args+=(-e "$k=${!k:-${kv#*=}}")
  done
  args+=("$STORM_IMAGE")
  d "${args[@]}" >/dev/null
  echo "  $n arrancado ($(ctr_name "$n"))"
done

[ -n "${DRY_RUN:-}" ] && exit 0
log "Esperando a que cada nodo responda /healthz en sus 4 procesos"
for n in "${NODES[@]}"; do
  ok=0
  for _ in $(seq 1 60); do
    if docker exec "$(ctr_name "$n")" storm-nodeinit healthcheck >/dev/null 2>&1; then ok=1; break; fi
    sleep 2
  done
  if [ "$ok" != 1 ]; then
    echo "ERROR: el nodo $n no quedó sano:"
    docker exec "$(ctr_name "$n")" storm-nodeinit healthcheck || true
    docker logs --tail 30 "$(ctr_name "$n")" || true
    exit 1
  fi
  echo "  $n: meta, store, worker y api responden"
done

log "Clúster listo"
docker ps --filter "name=storm-n" --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}'