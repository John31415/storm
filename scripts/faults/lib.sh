#!/usr/bin/env bash
# Funciones comunes de los scripts de fallo. Se cargan con:  source "$(dirname "$0")/lib.sh"
#
# Cómo se provoca cada fallo (todo desde el host, sin privilegios dentro de los nodos):
#   proceso      kill -9 del PID guardado por nodeinit en /run/storm/<proceso>.pid
#   revivir      touch /run/storm/control/start-<proceso>  (lo recoge nodeinit)
#   nodo         docker kill / docker start / docker pause
#   partición    mover contenedores entre redes Docker (docker network connect/disconnect)
#   pérdida/retraso de red   contenedor auxiliar `storm-netem` en el netns del nodo (tc netem)
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

NODES=(n1 n2 n3 n4 n5)
PROCS=(meta store worker api)
# shellcheck disable=SC2034  # NET lo usan los scripts que cargan esta librería
NET=storm-net
NETEM_IMAGE=storm-netem

log()  { echo "[$(date +%T)] $*"; }
die()  { echo "ERROR: $*" >&2; exit 1; }
covers() { echo "== Escenarios del curso cubiertos: $* =="; }
# Marca del instante del fallo en epoch ms, para correlacionar con logs (Fase 3).
trigger() { echo "TRIGGER epoch_ms=$(date +%s%3N) $*"; }

is_in() { local x="$1"; shift; local y; for y in "$@"; do [ "$x" = "$y" ] && return 0; done; return 1; }
is_node() { is_in "$1" "${NODES[@]}"; }
is_proc() { is_in "$1" "${PROCS[@]}"; }

# ctr <nodo>: id del contenedor (aunque esté parado).
ctr() {
  local id
  id=$(docker compose ps -a -q "$1" 2>/dev/null || true)
  [ -n "$id" ] || die "el nodo $1 no existe (¿ejecutaste scripts/cluster_up.sh?)"
  echo "$id"
}

# parse_target "n2:meta" | "n2"  =>  NODE, PROC ("" = nodo completo)
parse_target() {
  local t="$1"
  NODE="${t%%:*}"
  PROC=""
  if [[ "$t" == *:* ]]; then PROC="${t#*:}"; fi
  is_node "$NODE" || die "nodo inválido '$NODE' (usa ${NODES[*]})"
  if [ -n "$PROC" ]; then is_proc "$PROC" || die "proceso inválido '$PROC' (usa ${PROCS[*]})"; fi
  ctr "$NODE" >/dev/null
}

# health_ok <nodo> [proceso]: 0 si responde /healthz (todos los procesos, o solo uno).
health_ok() {
  local out
  out=$(docker compose exec -T "$1" storm-nodeinit healthcheck 2>/dev/null || true)
  if [ -n "${2:-}" ]; then
    grep -q "^$2 .*ok=true" <<<"$out"
  else
    [ -n "$out" ] && ! grep -q "ok=false" <<<"$out"
  fi
}

show_health() {
  local n="$1"
  echo "--- salud de $n"
  docker compose exec -T "$n" storm-nodeinit healthcheck 2>&1 | sed 's/^/    /' || echo "    (nodo no accesible)"
}

# wait_healthy <nodo> [proceso] [timeout_s]: imprime los segundos que tardó; 1 si expira.
wait_healthy() {
  local node="$1" proc="${2:-}" timeout="${3:-90}" t0
  t0=$(date +%s)
  while ! health_ok "$node" "$proc"; do
    [ $(( $(date +%s) - t0 )) -lt "$timeout" ] || return 1
    sleep 1
  done
  echo $(( $(date +%s) - t0 ))
}

kill_target() {  # usa NODE y PROC
  if [ -n "$PROC" ]; then
    trigger "kill -9 $NODE:$PROC"
    docker compose exec -T "$NODE" sh -c "kill -9 \"\$(cat /run/storm/${PROC}.pid)\"" \
      || die "no se pudo matar $NODE:$PROC (¿ya estaba caído? mira scripts/faults/status.sh)"
  else
    trigger "docker kill $NODE"
    docker kill "$(ctr "$NODE")" >/dev/null
  fi
}

start_target() {  # usa NODE y PROC
  if [ -n "$PROC" ]; then
    trigger "start $NODE:$PROC"
    docker compose exec -T "$NODE" touch "/run/storm/control/start-${PROC}"
  else
    trigger "docker start $NODE"
    docker start "$(ctr "$NODE")" >/dev/null
  fi
}

# --- redes -----------------------------------------------------------------------------------
nets_of() { docker inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}} {{end}}' "$1"; }

# --- netem (retraso y pérdida) -----------------------------------------------------------------
ensure_netem_image() {
  docker image inspect "$NETEM_IMAGE" >/dev/null 2>&1 && return 0
  log "Construyendo la imagen auxiliar $NETEM_IMAGE (una sola vez, ~10 MB)"
  docker build -q -t "$NETEM_IMAGE" -f scripts/faults/Dockerfile.netem scripts/faults >/dev/null \
    || die "no se pudo construir $NETEM_IMAGE (necesita bajar alpine y iproute2-tc)"
}

# netem_run <nodo> <argumentos de tc...>: ejecuta tc en el espacio de red del nodo.
netem_run() {
  local node="$1"; shift
  docker run --rm --network "container:$(ctr "$node")" --cap-add NET_ADMIN "$NETEM_IMAGE" tc "$@"
}

netem_set() {  # <nodo> <parámetros de netem, p. ej. "delay 200ms loss 10%">
  ensure_netem_image
  # shellcheck disable=SC2086
  netem_run "$1" qdisc replace dev eth0 root netem $2 || die "tc falló: ¿está cargado el módulo? prueba: sudo modprobe sch_netem"
}

netem_clear() { ensure_netem_image; netem_run "$1" qdisc del dev eth0 root 2>/dev/null || true; }
