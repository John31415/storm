#!/usr/bin/env bash
# Pruebas públicas deterministas (docs/PRUEBAS.md). Sin Docker.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
echo "== Go"
go build ./...
go test -count=1 ./...
echo "== Python"
uv run pytest -q
echo "== TODO EN VERDE"
