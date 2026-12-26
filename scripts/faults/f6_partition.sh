#!/usr/bin/env bash
# F6 — Symmetric partition.  Divide el clúster en DOS grupos que no se ven entre sí; dentro de
# cada grupo los nodos siguen comunicándose (cada grupo tiene su propia red Docker con los
# alias n1..n5, así que la resolución de nombres sigue funcionando dentro del grupo).
# Uso: bash scripts/faults/f6_partition.sh "n1,n2" "n3,n4,n5"      (se repara con f7_heal.sh)
# Los dos grupos deben cubrir exactamente los 5 nodos, sin repetir ninguno.
source "$(dirname "$0")/lib.sh"
covers "F6 (Symmetric partition)"
[ $# -eq 2 ] || die 'uso: f6_partition.sh "n1,n2" "n3,n4,n5"'
IFS=',' read -r -a A <<<"$1"; IFS=',' read -r -a B <<<"$2"
seen=" "
for n in "${A[@]}" "${B[@]}"; do
  is_node "$n" || die "nodo inválido '$n'"
  [[ "$seen" != *" $n "* ]] || die "el nodo $n aparece dos veces"
  seen+="$n "
done
[ $(( ${#A[@]} + ${#B[@]} )) -eq ${#NODES[@]} ] || die "los grupos deben cubrir los 5 nodos"

# Solo se mueve el PRIMER grupo (pon ahí la minoría). El segundo se queda en la red del clúster sin
# tocarse: mover los dos, nodo a nodo, incomunicaba a la mayoría durante el corte y le cambiaba la IP.
docker network inspect storm-partA >/dev/null 2>&1 || docker network create storm-partA >/dev/null
for n in "${A[@]}"; do
  id=$(ctr "$n")
  docker network connect --alias "$n" storm-partA "$id"
  docker network disconnect "$NET" "$id"
done
# Instante tomado al completar los connect/disconnect (cota superior del corte real).
trigger "partition [${A[*]}] | [${B[*]}] (instante tomado al completarla)"
log "Partición activa: [${A[*]}] | [${B[*]}]. Repara con: bash scripts/faults/f7_heal.sh"
