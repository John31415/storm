#!/usr/bin/env bash
# Eventos del agente worker en cada nodo (corto). Uso: bash scripts/worker_logs.sh [patrón]
pat="${1:-registered|runner_killed|self_lease|report_dropped|register_failed|heartbeat_failed|started_rejected}"
for n in 1 2 3 4 5; do
  echo "--- storm-n$n-1"
  docker logs "storm-n$n-1" 2>&1 | grep '"component":"worker"' | grep -E "$pat" | cut -c1-170 | tail -4
done
