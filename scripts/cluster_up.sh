#!/usr/bin/env bash
# Levanta el clúster STORM de 5 nodos (Fase 2) desde contenedores nuevos.
# NO construye la imagen: solo comprueba que exista (como hacía el script de la Fase 1).
# Conserva los volúmenes (estado de cada nodo). Para empezar de cero: cluster_down.sh --volumes
# Uso: bash scripts/cluster_up.sh [--build]
#   --build   construye la imagen antes de arrancar (equivale a scripts/build_image.sh)
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
IMAGE="${STORM_IMAGE:-storm:native}"
export STORM_IMAGE="$IMAGE"
NODES=(n1 n2 n3 n4 n5)
log() { echo "[$(date +%T)] $*"; }

command -v docker >/dev/null || { echo "ERROR: docker no está instalado"; exit 1; }
docker compose version >/dev/null 2>&1 || { echo "ERROR: falta el plugin 'docker compose'"; exit 1; }
[ -d datasets ] || { echo "ERROR: falta la carpeta datasets/ (ver docs/DATASETS.md)"; exit 1; }

if [ "${1:-}" = "--build" ]; then
  bash scripts/build_image.sh
fi
docker image inspect "$IMAGE" >/dev/null 2>&1 || {
  echo "ERROR: no existe la imagen $IMAGE."
  echo "Constrúyela una sola vez con:  bash scripts/build_image.sh   (puede tardar con red lenta)"
  exit 1
}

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

log "Eliminando contenedores previos (los volúmenes se conservan)"
docker compose down --remove-orphans >/dev/null 2>&1 || true

log "Arrancando 5 nodos"
docker compose up -d

log "Esperando a que cada nodo responda /healthz en sus 4 procesos"
for n in "${NODES[@]}"; do
  ok=0
  for _ in $(seq 1 60); do
    if docker compose exec -T "$n" storm-nodeinit healthcheck >/dev/null 2>&1; then ok=1; break; fi
    sleep 2
  done
  if [ "$ok" != 1 ]; then
    echo "ERROR: el nodo $n no quedó sano:"
    docker compose exec -T "$n" storm-nodeinit healthcheck || true
    docker compose logs --tail 30 "$n"
    exit 1
  fi
  echo "  $n: meta, store, worker y api responden"
done

log "Clúster listo"
docker compose ps --format 'table {{.Name}}\t{{.Status}}\t{{.Ports}}'
