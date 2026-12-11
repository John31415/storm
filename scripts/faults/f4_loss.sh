#!/usr/bin/env bash
# F4 — Packet loss.  Pierde un porcentaje de los paquetes de un nodo (tc netem sobre eth0).
# Uso: bash scripts/faults/f4_loss.sh <nodo> [porcentaje]    (por defecto 20)
#      bash scripts/faults/f4_loss.sh <nodo> --undo
# Requiere el módulo del kernel sch_netem (sudo modprobe sch_netem) y construye una vez la
# imagen auxiliar storm-netem. Comparte qdisc con f3_slow.sh delay.
source "$(dirname "$0")/lib.sh"
covers "F4 (Packet loss)"
[ $# -ge 1 ] || die "uso: f4_loss.sh <nodo> [porcentaje]  |  <nodo> --undo"
node="$1"; is_node "$node" || die "nodo inválido '$node'"
if [ "${2:-}" = "--undo" ]; then netem_clear "$node"; log "$node sin pérdida"; exit 0; fi
pct="${2:-20}"
[[ "$pct" =~ ^[0-9]+(\.[0-9]+)?$ ]] || die "porcentaje inválido: $pct"
trigger "netem loss ${pct}% $node"
netem_set "$node" "loss ${pct}%"
log "$node pierde el ${pct}% de sus paquetes. Revierte con: f4_loss.sh $node --undo   (o f7_heal.sh)"
