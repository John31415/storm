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
source scripts/cluster_env.sh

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
  id=$(docker inspect -f '{{.Id}}' "$(ctr_name "$1")" 2>/dev/null || true)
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
  out=$(docker exec "$(ctr_name "$1")" storm-nodeinit healthcheck 2>/dev/null || true)
  if [ -n "${2:-}" ]; then
    grep -q "^$2 .*ok=true" <<<"$out"
  else
    [ -n "$out" ] && ! grep -q "ok=false" <<<"$out"
  fi
}

show_health() {
  local n="$1" out
  echo "--- salud de $n"
  out=$(docker exec "$(ctr_name "$n")" storm-nodeinit healthcheck 2>&1 || true)
  if [ -z "$out" ]; then echo "    (sin respuesta)"; else echo "    ${out//$'\n'/$'\n'    }"; fi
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

kill_target() {  # usa NODE y PROC; devuelve != 0 si no pudo matarlo (p. ej. ya estaba caído)
  if [ -n "$PROC" ]; then
    # El instante se toma DENTRO del contenedor, justo antes del kill: así no incluye los
    # ~0,25 s de latencia de `docker exec` (medidos), que sesgaban los experimentos.
    local ts
    ts=$(docker exec "$(ctr_name "$NODE")" sh -c "date +%s%3N; kill -9 \"\$(cat /run/storm/${PROC}.pid)\"" 2>/dev/null) || return 1
    echo "TRIGGER epoch_ms=${ts%%$'\n'*} kill -9 $NODE:$PROC (reloj tomado dentro del contenedor)"
  else
    trigger "docker kill $NODE"
    docker kill "$(ctr "$NODE")" >/dev/null
  fi
}

start_target() {  # usa NODE y PROC
  if [ -n "$PROC" ]; then
    trigger "start $NODE:$PROC"
    docker exec "$(ctr_name "$NODE")" touch "/run/storm/control/start-${PROC}"
  else
    trigger "docker start $NODE"
    docker start "$(ctr "$NODE")" >/dev/null
  fi
}

# --- redes -----------------------------------------------------------------------------------
nets_of() { docker inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}} {{end}}' "$1"; }

# --- netem (retraso y pérdida) -----------------------------------------------------------------
# Dos formas de ejecutar `tc` dentro del espacio de red de un nodo, sin dar privilegios al nodo:
#   host    sudo nsenter -t <pid-del-contenedor> -n tc ...     (usa el `tc` de tu host; sin imágenes)
#   image   contenedor auxiliar storm-netem con --net=container:<nodo> y NET_ADMIN
# STORM_NETEM_MODE=host|image|auto (auto: host si existen `tc` y `nsenter`, si no image).
FAULT_STATE="${TMPDIR:-/tmp}/storm-faults"

netem_backend() {
  case "${STORM_NETEM_MODE:-auto}" in
    host|image) echo "$STORM_NETEM_MODE" ;;
    *) if command -v tc >/dev/null 2>&1 && command -v nsenter >/dev/null 2>&1; then echo host; else echo image; fi ;;
  esac
}

ensure_netem_image() {
  docker image inspect "$NETEM_IMAGE" >/dev/null 2>&1 && return 0
  log "Construyendo la imagen auxiliar $NETEM_IMAGE (una sola vez, ~10 MB)"
  docker build -q -t "$NETEM_IMAGE" -f scripts/faults/Dockerfile.netem scripts/faults >/dev/null \
    || die "no se pudo construir $NETEM_IMAGE (necesita alpine y iproute2-tc). Alternativa sin imágenes: STORM_NETEM_MODE=host (requiere tc y nsenter en el host)"
}

# netem_run <nodo> <argumentos de tc...>
netem_run() {
  local node="$1" pid sudo_cmd=()
  shift
  if [ "$(netem_backend)" = host ]; then
    pid=$(docker inspect -f '{{.State.Pid}}' "$(ctr "$node")")
    [ "$pid" != 0 ] || die "el nodo $node no está en ejecución"
    [ "$(id -u)" = 0 ] || sudo_cmd=(sudo)
    "${sudo_cmd[@]}" nsenter -t "$pid" -n tc "$@"
  else
    ensure_netem_image
    docker run --rm --network "container:$(ctr "$node")" --cap-add NET_ADMIN "$NETEM_IMAGE" tc "$@"
  fi
}

netem_set() {  # <nodo> <parámetros de netem, p. ej. "delay 200ms loss 10%">
  # shellcheck disable=SC2086
  netem_run "$1" qdisc replace dev eth0 root netem $2 \
    || die "tc falló (¿módulo cargado? prueba: sudo modprobe sch_netem)"
  mkdir -p "$FAULT_STATE" && touch "$FAULT_STATE/netem-$1"
}

# Solo deshace si este conjunto de scripts aplicó netem antes: no pide sudo ni imágenes en vano.
netem_clear() {
  [ -e "$FAULT_STATE/netem-$1" ] || return 0
  netem_run "$1" qdisc del dev eth0 root 2>/dev/null || true
  rm -f "$FAULT_STATE/netem-$1"
}
