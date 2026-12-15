#!/usr/bin/env bash
# F5 — Minority partition.  Aísla UN nodo del resto desconectándolo de la red del clúster.
# Sigue vivo y sus procesos locales siguen corriendo; ni oye ni se le oye.
# Uso: bash scripts/faults/f5_partition.sh <nodo>      (se repara con f7_heal.sh)
# Nota: al perder su única red, el puerto publicado de la API de ese nodo deja de responder
# desde el host; usa `docker exec storm-nX-1 ...` para observarlo desde dentro.
source "$(dirname "$0")/lib.sh"
covers "F5 (Minority partition)"
[ $# -eq 1 ] || die "uso: f5_partition.sh <nodo>"
node="$1"; is_node "$node" || die "nodo inválido '$node'"
id=$(ctr "$node")
docker network disconnect "$NET" "$id"
# El instante se toma al volver `disconnect`: cota superior del aislamiento real (la red
# ya estaba cortada), no incluye latencia previa a la acción.
trigger "network disconnect $node (instante tomado tras volver docker)"
log "$node aislado. Repara con: bash scripts/faults/f7_heal.sh"
