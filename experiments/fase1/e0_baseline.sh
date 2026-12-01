#!/usr/bin/env bash
# E0 (F0): linea base. Un job tfidf_logreg SOLO en el cluster, 3 repeticiones seguidas.
# Mide cuanto tarda un job aislado, para interpretar E3 y la comparacion Ray/nativo.
# Uso: bash experiments/fase1/e0_baseline.sh
set -u
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster
new_run e0

snap_nodes antes
snap_status antes

DS=$(register_dataset news-e0 ag-news/ag-news-train.jsonl)
log "dataset=$DS"
echo "repeticion job segundos estado | worker | error" > "$RUN/resultados.txt"

for r in 1 2 3; do
  T0=$(date +%s.%N)
  JOB=$(create_job "$DS" tfidf_logreg label)
  wait_terminal "$JOB" 180 1 "r$r" || {
    log "ABORTA: timeout esperando repeticion $r"
    exit 1
  }
  DT=$(elapsed "$T0")
  echo "$r $JOB $DT $(job_line "$JOB")" >> "$RUN/resultados.txt"
  log "repeticion $r: $DT s"
done

snap_nodes despues
python3 - "$RUN/resultados.txt" <<'PY' | tee -a "$LOG" "$RUN/resumen.txt"
import sys
rows = [l.split() for l in open(sys.argv[1]).read().splitlines()[1:]]
t = [float(r[2]) for r in rows]
print(f"duraciones (s): {t}")
mean = sum(t) / len(t)
print(f"media {mean:.1f} s, min {min(t):.1f} s, max {max(t):.1f} s, dispersion {((max(t) - min(t)) / mean * 100) if mean else 0:.0f} %")
PY
log "FIN. Evidencia en $RUN"