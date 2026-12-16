#!/usr/bin/env bash
# STORM — paquete de código para el Bloque 3 (workers y scheduling).
# Uso (desde la raíz del repo, rama native-go-runtime):
#   bash scripts/bundle_bloque_3.sh
# Genera bundle_bloque_3.txt (un solo fichero con cabeceras por archivo) y
# bundle_bloque_3_resumen.txt (estado, tamaños y archivos que faltan).
# Solo lee: no modifica nada del repo.
set -u
cd "$(git rev-parse --show-toplevel)" || exit 1

OUT=bundle_bloque_3.txt
SUM=bundle_bloque_3_resumen.txt
: > "$OUT"; : > "$SUM"
MISSING=()

add() {  # add <ruta>
  local f="$1"
  if [ -f "$f" ]; then
    printf '\n===== FILE: %s (%s líneas) =====\n' "$f" "$(wc -l < "$f")" >> "$OUT"
    cat "$f" >> "$OUT"
  else
    MISSING+=("$f")
  fi
}

addglob() {  # addglob <patrón git pathspec>...
  local f
  while IFS= read -r f; do add "$f"; done < <(git ls-files -- "$@" | sort)
}

# --- Go: meta y Raft (API que usarán los comandos nuevos) ---
addglob 'internal/meta/*.go'
add internal/raft/types.go
addglob 'internal/raft/raftsim/*.go'     # arnés: cluster simulado y comprobador de invariantes
addglob 'cmd/meta/*.go'

# --- Go: worker, nodeinit y utilidades ---
addglob 'cmd/worker/*.go'
addglob 'cmd/store/*.go'
addglob 'cmd/nodeinit/*.go'
addglob 'internal/proto/*.go'
addglob 'internal/httpx/*.go'
addglob 'internal/config/*.go'
addglob 'internal/clock/*.go'
addglob 'internal/simnet/*.go'
addglob 'internal/logx/*.go'
addglob 'internal/ids/*.go'
addglob 'internal/service/*.go'
add go.mod

# --- Python: runner y especificación ejecutable ---
add src/storm/worker/run.py
addglob 'src/storm/worker/*.py'
addglob 'src/storm/**/fake_cluster*.py'
addglob 'src/storm/domain/job.py'
addglob 'tests/unit/test_fake_cluster.py'
addglob 'tests/**/test_worker_run*.py'

# --- Scripts de clúster y fallos ---
add scripts/cluster_env.sh
add scripts/cluster_up.sh
add scripts/cluster_down.sh
addglob 'scripts/faults/*.sh'
add Dockerfile

{
  echo "== estado"
  echo "rama:   $(git rev-parse --abbrev-ref HEAD)"
  echo "commit: $(git rev-parse --short HEAD)"
  echo "sucio:  $(git status --porcelain | wc -l) archivo(s) sin commitear"
  echo
  echo "== últimos commits"
  git --no-pager log --oneline -8
  echo
  echo "== tamaño del paquete"
  wc -c "$OUT" | awk '{printf "%d bytes (~%d KB)\n",$1,$1/1024}'
  grep -c '^===== FILE:' "$OUT" | awk '{print $1" archivos incluidos"}'
  echo
  echo "== los 12 archivos más largos del paquete"
  grep '^===== FILE:' "$OUT" | sed -E 's/===== FILE: (.*) \(([0-9]+) líneas\) =====/\2 \1/' | sort -rn | head -12
  echo
  echo "== no encontrados (normal si aún no existen)"
  printf '%s\n' "${MISSING[@]:-ninguno}"
  echo
  echo "== go test (corto, sin caché)"
  if command -v go >/dev/null 2>&1; then
    go build ./... 2>&1 | tail -5
    go test -race -short -count=1 ./... 2>&1 | tail -15
  else
    echo "go no está en PATH"
  fi
} > "$SUM" 2>&1

cat "$SUM"
echo
echo "Adjunta: $OUT  (y pega solo el bloque de arriba si hace falta)"