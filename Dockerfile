# syntax=docker/dockerfile:1
# Imagen única de STORM (Fase 2): binarios Go estáticos + API/ML en Python.
# Etapa 1: compilar los procesos Go. Etapa 2: entorno Python + binarios.

FROM golang:1.23-alpine AS gobuild
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
RUN set -eux; \
    for c in meta store worker nodeinit blobctl; do \
      CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/storm-$c ./cmd/$c; \
    done

FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir uv

# Red lenta o inestable: uv descarga en paralelo y su timeout por defecto es de 30 s por
# petición, así que un paquete pequeño puede quedarse sin turno tras los grandes (scipy,
# numpy, pandas) y fallar. Menos paralelismo y más paciencia; la caché de BuildKit
# conserva lo ya descargado entre intentos. UV_LINK_MODE=copy: la caché es otro montaje.
ENV UV_HTTP_TIMEOUT=300 \
    UV_CONCURRENT_DOWNLOADS=2 \
    UV_LINK_MODE=copy

# Dependencias primero: esta capa solo se rehace si cambian pyproject.toml o uv.lock.
COPY pyproject.toml uv.lock README.md ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-install-project
COPY src/ ./src/
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev

COPY --from=gobuild /out/ /usr/local/bin/
ENV PATH="/app/.venv/bin:$PATH" \
    STORM_BIN_DIR=/usr/local/bin \
    STORM_RUN_DIR=/run/storm

# El PID 1 real lo pone `init: true` (tini) en el compose: recoge huérfanos, p. ej.
# el subproceso Python del worker si su padre muere.
ENTRYPOINT ["storm-nodeinit"]
