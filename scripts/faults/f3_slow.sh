#!/usr/bin/env bash
# F3 — Slow node.  Tres formas de ralentizar un nodo:
#   cpu     limita la CPU del contenedor (docker update --cpus)        valor: CPUs, por defecto 0.2
#   delay   añade latencia de red a todo su tráfico (tc netem)         valor: milisegundos, por defecto 300
#   freeze  congela todos sus procesos (docker pause): ni responde ni cae
# Uso: bash scripts/faults/f3_slow.sh <nodo> cpu|delay|freeze [valor]
#      bash scripts/faults/f3_slow.sh <nodo> --undo      (revierte las tres formas)
# `delay` y la pérdida de f4_loss.sh comparten el mismo qdisc: aplicar uno sustituye al otro.
# `delay` usa `sudo nsenter ... tc` del host (o la imagen storm-netem); ver STORM_NETEM_MODE en lib.sh.
source "$(dirname "$0")/lib.sh"
covers "F3 (Slow node)"
[ $# -ge 2 ] || die "uso: f3_slow.sh <nodo> cpu|delay|freeze [valor]  |  <nodo> --undo"
node="$1"; mode="$2"; value="${3:-}"
is_node "$node" || die "nodo inválido '$node'"
id=$(ctr "$node")
case "$mode" in
  cpu)    trigger "docker update --cpus=${value:-0.2} $node"
          docker update --cpus="${value:-0.2}" "$id" >/dev/null ;;
  delay)  trigger "netem delay ${value:-300}ms $node"
          netem_set "$node" "delay ${value:-300}ms" ;;
  freeze) trigger "docker pause $node"
          docker pause "$id" >/dev/null ;;
  --undo) docker unpause "$id" >/dev/null 2>&1 || true
          docker update --cpus=2 "$id" >/dev/null
          netem_clear "$node"
          log "$node restaurado (CPU 2, sin retraso, descongelado)"; exit 0 ;;
  *) die "modo inválido '$mode' (cpu|delay|freeze|--undo)" ;;
esac
log "$node ralentizado ($mode). Revierte con: f3_slow.sh $node --undo   (o f7_heal.sh)"
