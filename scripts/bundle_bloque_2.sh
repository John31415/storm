#!/usr/bin/env bash
# Reúne en UN solo archivo de texto el código que el chat del Bloque 2 necesita ver.
# Uso (desde la raíz del repo):  bash scripts/bundle_bloque_2.sh   ->  bloque2_codigo.txt
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
OUT=bloque2_codigo.txt
FILES=(
  go.mod
  cmd/meta/main.go
  internal/clock/clock.go internal/clock/manual.go internal/clock/clock_test.go
  internal/simnet/simnet.go internal/simnet/simnet_test.go
  internal/proto/proto.go
  internal/service/service.go
  internal/config/config.go
  internal/httpx/auth.go internal/httpx/client.go internal/httpx/json.go
  internal/httpx/middleware.go internal/httpx/server.go
  internal/logx/logx.go
  internal/ids/ids.go
  internal/nodeinit/layout.go
  docker-compose.yml
  src/storm/infrastructure/cluster/fake_cluster.py
  tests/unit/test_fake_cluster.py
  src/storm/domain/job.py src/storm/domain/model.py src/storm/domain/dataset.py
  src/storm/application/interfaces/job_repository.py
  src/storm/application/interfaces/model_repository.py
  src/storm/application/interfaces/dataset_repository.py
  src/storm/application/interfaces/cluster.py
)
: > "$OUT"
for f in "${FILES[@]}"; do
  [ -f "$f" ] || { echo "ERROR: falta $f" >&2; exit 1; }
  { echo; echo "=================== $f ==================="; cat "$f"; } >> "$OUT"
done
echo "Listo: $OUT ($(wc -l < "$OUT") líneas, ${#FILES[@]} archivos)"
