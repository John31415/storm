#!/usr/bin/env bash
# Paquete de código para el chat del Bloque 6: bloque6_codigo.tar.gz (en la raíz del repo).
# Incluye todo lo necesario para razonar sobre el código sin datos de experimentos ni datasets.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
OUT=bloque6_codigo.tar.gz
tar czf "$OUT" \
  --exclude='__pycache__' --exclude='*.pyc' --exclude='.venv' --exclude='.pytest_cache' --exclude='.ruff_cache' \
  Dockerfile README.md go.mod pyproject.toml cmd internal scripts src tests testdata
echo "$OUT  $(du -h "$OUT" | cut -f1)  ($(tar tzf "$OUT" | wc -l) ficheros)"
