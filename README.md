# STORM

**S**calable **T**raining, **O**rchestration, **R**eplication and **M**achine Learning Model Deployment.

Plataforma distribuida para entrenar y servir modelos de aprendizaje automático. Cinco nodos, sin Ray: la coordinación está escrita en Go con la biblioteca estándar; el ML y la API, en Python. La versión con Ray (Fase 1) está en la rama `ray-prototype`.

La arquitectura, las garantías y sus límites están en [`report/informe.pdf`](report/informe.pdf).

## Qué hace

- Registra datasets y ejecuta trabajos de entrenamiento concurrentes (`linear_regression`, `tfidf_logreg`, `kmeans`, `mlp`).
- Versiona cada modelo, con un solo modelo activo por nombre, y sirve inferencia sobre él.
- Expone el estado de trabajos y workers y las estadísticas de inferencia.

Interfaz web: [STORM UI](https://github.com/John31415/storm-ui).

## Requisitos

| Herramienta | Versión usada | Para qué |
|---|---|---|
| Docker | 29.10.0 | Clúster (con `docker run`, sin `docker compose`) |
| Go | 1.27.4 | Pruebas |
| uv | 0.13.9 | Pruebas de Python |
| `python3`, `curl`, `unzip` | — | Scripts |

## 1. Pruebas (sin Docker)

```bash
bash scripts/test_public.sh
```

Compila y prueba Go y ejecuta las pruebas de Python. Qué cubre cada una: [`docs/PRUEBAS.md`](docs/PRUEBAS.md). Con detector de carreras: `go test -race ./...`.

## 2. Datasets

No se versionan. Van en `datasets/` (ver [`docs/DATASETS.md`](docs/DATASETS.md)):

```bash
bash scripts/download_datasets.sh
```

## 3. Clúster

```bash
bash scripts/build_image.sh     # repetir tras tocar Go o Python: el código va dentro de la imagen
bash scripts/cluster_fresh.sh   # BORRA el estado y levanta 5 nodos; espera 5 workers
python3 scripts/smoke_api.py    # recorre el contrato de extremo a extremo (PASS/FAIL)
bash scripts/cluster_down.sh    # conserva los volúmenes; --volumes los borra
```

`cluster_up.sh` levanta el clúster conservando el estado. La primera vez crea `.env` con tokens aleatorios (no se versiona).

| Nodo | API | `meta` (diagnóstico) |
|---|---|---|
| n1 … n5 | `localhost:8001` … `8005` | `localhost:9001` … `9005` |

`store` y `worker` no se publican.

## 4. Uso de la API

La API v1 es la misma en los cinco nodos. **Ante un fallo, el cliente debe probar otro nodo.**

```bash
curl -s localhost:8001/datasets -H 'Content-Type: application/json' \
  -d '{"name":"auto-mpg","path":"auto-mpg/auto-mpg.csv"}'

curl -s localhost:8001/jobs -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-1' \
  -d '{"dataset_id":"<id>","algorithm":"linear_regression","target":"mpg"}'

curl -s localhost:8002/jobs
```

| Método | Ruta | Descripción |
|---|---|---|
| POST, GET | `/datasets`, `/datasets/{id}` | Registrar y consultar datasets |
| POST, GET | `/jobs`, `/jobs/{id}` | Enviar y consultar trabajos |
| GET | `/workers` | Workers |
| GET | `/models`, `/models/{id}` | Modelos y versiones |
| POST | `/models/{id}/deploy` | Activar una versión (también rollback) |
| POST | `/inference/{model_id}` | Inferencia sobre el modelo activo |
| GET | `/inference/stats` | Estadísticas |

## 5. Fallos

Dos nodos caídos a la vez, y su vuelta:

```bash
docker kill storm-n4-1 storm-n5-1
docker start storm-n4-1 storm-n5-1
```

Partición 4 | 1 (el primer grupo es el que se aísla) y reparación:

```bash
bash scripts/faults/f6_partition.sh "n5" "n1,n2,n3,n4"
bash scripts/faults/f7_heal.sh
```

El resto de inyectores está en `scripts/faults/`. Las campañas, con sus predicciones y resultados, en `scripts/experiments/`, `scripts/run_campaign_b*.sh`, `docs/experimentos/` y `experiments/`.

## Estructura

```
cmd/            meta, store, worker, nodeinit, blobctl
internal/       raft, meta, store, worker, blobclient y utilidades
src/storm/      api, application, domain, infrastructure, ml, serving, worker
tests/          pruebas de Python (las de Go van junto al código)
scripts/        clúster, fallos y experimentos
docs/           fichas de componentes y registros experimentales
report/         informe de arquitectura (LaTeX y PDF)
```

## Uso de IA

Declaración en [`docs/IA_USO.md`](docs/IA_USO.md).

## Nota sobre marcas

Ray y el resto de sistemas citados se mencionan con fines descriptivos. STORM no tiene afiliación con ellos.
