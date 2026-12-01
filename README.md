# STORM

**S**calable **T**raining, **O**rchestration, **R**eplication and **M**achine Learning Model Deployment.

Plataforma distribuida para entrenar y servir modelos de aprendizaje automático.

**Estado:** Fase 1 (prototipo sobre Ray, contrato observable congelado). La Fase 2 sustituirá Ray por mecanismos distribuidos propios.

## Qué hace

- Registra datasets, envía trabajos de entrenamiento y los ejecuta de forma concurrente en varios workers.
- Guarda cada modelo entrenado como artefacto versionado; un puntero marca la versión activa.
- Sirve inferencia sobre el modelo activo y expone estadísticas (total, errores, latencia media y p95).
- Expone el estado de los trabajos y de los workers.

Algoritmos: `linear_regression`, `tfidf_logreg`, `kmeans` y `mlp`.

## Interfaz web

[STORM UI](https://github.com/John31415/storm-ui) — Interfaz web para interactuar con la plataforma STORM.

## Arranque rápido

Requisitos: Docker y los datasets del profesor en `datasets/` (no se versionan).

```bash
docker build -t storm:0.3 .       # solo la primera vez
bash scripts/cluster_up.sh        # head, 2 workers y API
curl http://127.0.0.1:8000/workers
bash scripts/cluster_down.sh      # elimina los contenedores; no borra datos
```

Los pasos manuales, la operación diaria y los problemas conocidos están en `docs/GUIA_DOCKER_FASE_1.md`.

## API

| Método | Ruta | Descripción |
|---|---|---|
| POST, GET | `/datasets`, `/datasets/{id}` | Registrar y consultar datasets |
| POST, GET | `/jobs`, `/jobs/{id}` | Enviar y consultar trabajos de entrenamiento |
| GET | `/workers` | Workers conocidos |
| GET | `/models`, `/models/{id}` | Modelos y versiones |
| POST | `/models/{id}/deploy` | Activar una versión (también sirve de rollback) |
| POST | `/inference/{model_id}` | Inferencia sobre el modelo activo |
| GET | `/inference/stats` | Estadísticas de inferencia |

El contrato exportado está en `docs/openapi-fase1.json`.

## Tests

```bash
uv sync
uv run pytest tests/unit -q                    # unitarios
uv run pytest tests/integration tests/e2e -q   # arrancan un Ray local
```

## Documentación

| Documento | Contenido |
|---|---|
| `docs/FASE1.md` | Entregable de la Fase 1: arquitectura, contrato, mapa de dependencias de Ray y experimentos |
| `docs/ARQUITECTURA_FASE_1.md` | Capas, decisiones y deudas conocidas |
| `docs/GUIA_DOCKER_FASE_1.md` | Montaje y operación del clúster Docker |
| `experiments/fase1/` | Scripts y evidencia de los experimentos |

## Estructura

```
src/storm/
  api/              FastAPI, esquemas y errores
  application/      servicios e interfaces
  domain/           entidades
  infrastructure/   ejecución (Ray), almacenamiento (SQLite, filesystem)
  ml/               algoritmos de entrenamiento
  serving/          carga de modelos para inferencia
tests/              unit, integration, e2e
scripts/            arranque y parada del clúster
```

## Nota sobre marcas

Ray y el resto de sistemas citados en la documentación se mencionan con fines descriptivos. STORM no tiene afiliación con ellos.