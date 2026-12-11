#!/usr/bin/env bash
# F1 — Single process crash.  Con solo <nodo>: caída del nodo completo (todos sus procesos).
# Uso: bash scripts/faults/f1_kill.sh <nodo>[:<proceso>]
#   ej.: n2:meta   n3:worker   n1:store   n4:api   |   n5 (nodo entero)
# Nada reinicia el proceso (nodeinit con STORM_NODEINIT_RESTART=never): es un fallo real.
source "$(dirname "$0")/lib.sh"
covers "F1 (Single process crash; sin <proceso>, caída de nodo completo)"
[ $# -eq 1 ] || die "uso: f1_kill.sh <nodo>[:<proceso>]"
parse_target "$1"
show_health "$NODE"
kill_target || die "no se pudo matar $1 (¿ya estaba caído? mira scripts/faults/status.sh)"
sleep 1
show_health "$NODE"
