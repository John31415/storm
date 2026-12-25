#!/usr/bin/env bash
# Material para el chat del Bloque 6. NO empaqueta todo el repo: el asistente lee solo lo que pide.
#   REPO_MAP.md              mapa del repo (una línea por fichero: tamaño y resumen); es pequeño
#   bloque6_codigo.tar.gz    selección MÍNIMA de ficheros que el Bloque 6 va a tocar (los inexistentes se omiten)
# El resto del código se pide en el chat con `cat` / `git grep`. Edita SELECTION para ajustar.
set -euo pipefail
cd "$(git rev-parse --show-toplevel 2>/dev/null || pwd)"

python3 - <<'PY' > REPO_MAP.md
import ast, os, pathlib, re, subprocess

def tracked():
    try:
        out = subprocess.check_output(["git", "ls-files"], text=True, stderr=subprocess.DEVNULL).split("\n")
    except Exception:
        skip = {".venv", "__pycache__", ".git", "node_modules", ".pytest_cache", ".ruff_cache"}
        out = [str(p) for p in pathlib.Path(".").rglob("*") if p.is_file() and not (set(p.parts) & skip)]
    return sorted(f for f in out if f)

def summary(path, text):
    try:
        if path.endswith(".py"):
            doc = ast.get_docstring(ast.parse(text))
            return doc.strip().splitlines()[0] if doc else ""
        if path.endswith(".go"):
            lines = text.splitlines()
            for i, l in enumerate(lines):
                if l.startswith("package "):
                    block = [x[2:].strip() for x in lines[:i] if x.startswith("//")]
                    if block:
                        return block[0]
                    break
            for l in lines:
                if l.startswith("// ") and not l.startswith("// +build"):
                    return l[3:].strip()
        if path.endswith(".sh"):
            for l in text.splitlines()[1:6]:
                if l.startswith("#"):
                    return l.lstrip("# ").strip()
    except Exception:
        pass
    return ""

print("# Mapa del repositorio (generado por scripts/bundle_bloque_6.sh)\n")
print("Una línea por fichero: ruta (líneas) — resumen. Los tests se listan solo por nombre.\n")
groups = {}
for f in tracked():
    if not f.startswith(("src/", "internal/", "cmd/", "scripts/", "tests/", "testdata/")):
        continue
    if not f.endswith((".py", ".go", ".sh", ".json")):
        continue
    groups.setdefault(os.path.dirname(f), []).append(f)
for d, files in sorted(groups.items()):
    print(f"## {d}/")
    tests = [os.path.basename(f) for f in files if f.endswith("_test.go") or os.path.basename(f).startswith("test_")]
    for f in files:
        b = os.path.basename(f)
        if b in tests or b == "__init__.py":
            continue
        try:
            text = open(f, encoding="utf-8").read()
        except Exception:
            continue
        s = summary(f, text)
        print(f"- `{b}` ({text.count(chr(10)) + 1}){' — ' + s if s else ''}")
    if tests:
        print(f"- tests: {', '.join(sorted(tests))}")
    print()
PY

SELECTION=(
  Dockerfile go.mod pyproject.toml
  scripts/build_image.sh scripts/cluster_env.sh scripts/cluster_up.sh scripts/cluster_down.sh scripts/cluster_fresh.sh
  scripts/smoke_api.py scripts/run_campaign_b5.sh
  scripts/experiments/api_lib.py scripts/experiments/api_experiments.py
  scripts/faults
  internal/meta/server.go internal/meta/worker_server.go internal/meta/repair.go internal/meta/replicas.go internal/meta/errors.go
  internal/store/server.go internal/worker/agent.go internal/worker/httpmeta.go internal/blobclient/client.go
  src/storm/infrastructure/cluster
  src/storm/api/app.py src/storm/api/settings.py src/storm/api/errors.py
  src/storm/application/services/deployment_service.py src/storm/application/services/job_service.py
)
PRESENT=(REPO_MAP.md)
for p in "${SELECTION[@]}"; do [ -e "$p" ] && PRESENT+=("$p"); done
OUT=bloque6_codigo.tar.gz
tar czf "$OUT" --exclude='__pycache__' --exclude='*.pyc' "${PRESENT[@]}"
echo "REPO_MAP.md  $(wc -l < REPO_MAP.md) líneas, $(du -h REPO_MAP.md | cut -f1)"
echo "$OUT  $(du -h "$OUT" | cut -f1), $(tar tzf "$OUT" | grep -vc '/$') ficheros (de $(git ls-files 2>/dev/null | wc -l) del repo)"
