#!/usr/bin/env bash
# Levanta el cluster STORM (Fase 1) desde cero, en el orden correcto: head -> workers -> API.
# Solo crea/elimina CONTENEDORES. No toca la BD, los artefactos ni los datasets (viven en el host).
# Uso: bash scripts/cluster_up.sh      (desde cualquier carpeta del repo)
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
IMAGE="${STORM_IMAGE:-storm:ray}"
NET=storm-net
ROOT="$(pwd)"

log() { echo "[$(date +%T)] $*"; }

docker image inspect "$IMAGE" >/dev/null 2>&1 || { echo "ERROR: no existe la imagen $IMAGE (docker build -t $IMAGE .)"; exit 1; }
mkdir -p artifacts data
docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null

log "Eliminando contenedores previos (si existen)"
docker rm -f storm-api storm-worker-1 storm-worker-2 storm-head >/dev/null 2>&1 || true

# Variables y codigo comunes: el codigo se monta por volumen (solo lectura), ver la guia Docker.
COMMON=(-e STORM_DATASETS_ROOT=/data/datasets -e STORM_ARTIFACTS_ROOT=/data/artifacts
        -e PYTHONPATH=/app/src -v "$ROOT/src:/app/src:ro")

alive_workers() {
  docker exec storm-head ray list nodes --format json 2>/dev/null | python3 -c "
import sys, json
print(sum(1 for n in json.load(sys.stdin) if n['state'] == 'ALIVE' and not n['is_head_node']))" 2>/dev/null || echo 0
}

# --- 1. head ------------------------------------------------------------------------------
log "Arrancando storm-head"
docker run -d --name storm-head --network "$NET" --hostname storm-head \
  -p 8265:8265 \
  -v "$ROOT/datasets:/data/datasets:ro" -v "$ROOT/artifacts:/data/artifacts" \
  "${COMMON[@]}" \
  "$IMAGE" ray start --head --node-ip-address=storm-head --port=6379 \
  --dashboard-host=0.0.0.0 --num-cpus=0 --block >/dev/null

for i in $(seq 1 30); do
  docker exec storm-head ray status >/dev/null 2>&1 && break
  sleep 2
done
docker exec storm-head ray status >/dev/null 2>&1 || { echo "ERROR: el head no responde"; docker logs --tail 20 storm-head; exit 1; }

# --- 2. workers (2 CPU, 3 GB, /dev/shm de 1 GB) -----------------------------------------------
for n in 1 2; do
  log "Arrancando storm-worker-$n"
  docker run -d --name "storm-worker-$n" --network "$NET" --hostname "storm-worker-$n" \
    --cpus=2 --memory=3g --shm-size=1g \
    -v "$ROOT/datasets:/data/datasets:ro" -v "$ROOT/artifacts:/data/artifacts" \
    "${COMMON[@]}" \
    "$IMAGE" ray start --address=storm-head:6379 --node-ip-address="storm-worker-$n" \
    --num-cpus=2 --block >/dev/null
done

for i in $(seq 1 45); do
  [ "$(alive_workers)" = "2" ] && break
  sleep 2
done
[ "$(alive_workers)" = "2" ] || { echo "ERROR: no se registraron los 2 workers"; docker exec storm-head ray status; exit 1; }

# --- 3. API ---------------------------------------------------------------------------------------
log "Arrancando storm-api"
docker run -d --name storm-api --network "$NET" --hostname storm-api \
  -p 8000:8000 \
  -v "$ROOT/datasets:/data/datasets:ro" -v "$ROOT/artifacts:/data/artifacts:ro" \
  -v "$ROOT/data:/data/db" \
  -e STORM_DATASETS_ROOT=/data/datasets -e STORM_ARTIFACTS_ROOT=/data/artifacts \
  -e STORM_DATABASE_URL=sqlite:////data/db/storm.db \
  -e STORM_RAY_ADDRESS=ray://storm-head:10001 \
  -e STORM_RAY_DASHBOARD_ADDRESS=http://storm-head:8265 \
  -e PYTHONPATH=/app/src -v "$ROOT/src:/app/src:ro" \
  "$IMAGE" >/dev/null

for i in $(seq 1 45); do
  [ "$(curl -s -m 3 -o /dev/null -w '%{http_code}' http://127.0.0.1:8000/workers || true)" = "200" ] && break
  sleep 2
done
[ "$(curl -s -m 3 -o /dev/null -w '%{http_code}' http://127.0.0.1:8000/workers || true)" = "200" ] || {
  echo "ERROR: la API no responde"; docker logs --tail 20 storm-api; exit 1; }

# --- 4. Resumen -------------------------------------------------------------------------------------
log "Cluster listo"
docker ps --filter name=storm- --format 'table {{.Names}}\t{{.Status}}\t{{.Image}}'
docker exec storm-head ray status | sed -n '/Resources/,$p'
curl -s http://127.0.0.1:8000/workers
echo