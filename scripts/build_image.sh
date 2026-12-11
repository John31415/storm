#!/usr/bin/env bash
# Construye la imagen de STORM UNA vez (igual que `docker build -t storm:ray .` en la Fase 1).
# Con red lenta puede tardar decenas de minutos; se reintenta si falla una descarga, y la
# caché de BuildKit conserva lo ya descargado entre intentos.
# Uso: bash scripts/build_image.sh
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
IMAGE="${STORM_IMAGE:-storm:native}"
command -v docker >/dev/null || { echo "ERROR: docker no está instalado"; exit 1; }

for attempt in 1 2 3; do
  echo "[$(date +%T)] Construyendo $IMAGE (intento $attempt de 3)"
  if docker build -t "$IMAGE" .; then
    echo "[$(date +%T)] Imagen lista: $IMAGE"
    docker image inspect "$IMAGE" --format 'id {{.Id}} creada {{.Created}} tamaño {{.Size}} bytes'
    exit 0
  fi
  echo "[$(date +%T)] Falló el intento $attempt."
  sleep 5
done
echo "ERROR: no se pudo construir la imagen tras 3 intentos."
echo "Diagnóstico de red: ver el comando de prueba en el mensaje de ayuda del bloque."
exit 1
