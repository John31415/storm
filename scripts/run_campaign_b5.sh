#!/usr/bin/env bash
# Campaña del Bloque 5 (docs/EXPERIMENTOS_BLOQUE_5.md). Lanza cada escenario sobre un clúster limpio
# cuando es sensible al tiempo. Un código de salida 1 de un escenario significa «alguna predicción
# FUERA de rango» (es un resultado, no un error): la campaña sigue.
#
#   bash scripts/run_campaign_b5.sh              # todo (~45-60 min)
#   ONLY="control a0" bash scripts/run_campaign_b5.sh
set -uo pipefail
cd "$(dirname "$0")/.."
OUT=experiments/fase2/api
mkdir -p "$OUT"
ONLY="${ONLY:-}"
want() { [ -z "$ONLY" ] || [[ " $ONLY " == *" $1 "* ]]; }

fresh() {   # fresh [VAR=valor ...]: clúster limpio, con variables opcionales para el api
  echo "### cluster_fresh $*"
  if ! env "$@" bash scripts/cluster_fresh.sh >"$OUT/fresh.log" 2>&1; then
    echo "cluster_fresh falló:"; tail -8 "$OUT/fresh.log"; exit 2
  fi
}
run() {     # run <escenario> [args]
  local name="$1"; shift
  echo; echo "### $name $*"
  python3 scripts/experiments/api_experiments.py "$name" "$@" 2>&1 | tee "$OUT/$name.log"
}

if want control || want a0 || want a1; then fresh STORM_API_ACTIVE_TTL_MS=1000; fi
want control && run control
want a0      && run a0
want a1      && run a1
want a2      && { fresh STORM_API_ACTIVE_TTL_MS=1000; run a2; }
want a3      && { fresh STORM_API_ACTIVE_TTL_MS=1000; run a3; }
want a3d     && { fresh STORM_API_ACTIVE_TTL_MS=1000; run a3d; }
want d1      && { fresh STORM_API_ACTIVE_TTL_MS=1000; run d1; }
want d2      && { fresh STORM_API_ACTIVE_TTL_MS=1000; run d2; }
want d3      && { fresh STORM_API_ACTIVE_TTL_MS=1000; run d3; }
want d4      && { fresh STORM_API_ACTIVE_TTL_MS=1000; run d4; }
want a5      && { fresh STORM_API_ACTIVE_TTL_MS=1000; run a5; }
want a6      && { fresh STORM_API_ACTIVE_TTL_MS=1000; run a6 --ttl-ms 1000;
                  fresh STORM_API_ACTIVE_TTL_MS=0;    run a6 --ttl-ms 0; }
want a7      && { fresh STORM_API_ACTIVE_TTL_MS=1000; run a7 ${A7_AFTER_FIX:+--after-fix}; }
echo; echo "### campaña terminada; datos en $OUT/"
