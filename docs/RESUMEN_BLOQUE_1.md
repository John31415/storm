# RESUMEN DE ESTADO — cierre del Bloque 1 (11 dic 2026)

Rama de trabajo: `native-go-runtime` (HEAD `bcc900a` antes de los documentos de cierre).
La Fase 1 sigue intacta en la rama `ray-prototype` (`ad0935a`). `main` no se toca hasta que el sistema nativo esté completo.

## Hecho (17 commits sobre `ad0935a`)

| Entregable | Commits | Verificación |
|---|---|---|
| `docs/PROTOCOLO.md` (frontera Python↔Go) | `9746c89` | revisión; contradicción de §5.7 corregida |
| Refactor Python: `Job` con `attempt`/`worker`/`error_code`, `JobService` de solo lectura, `ClusterPorts`, `WorkerDirectory`, `FakeCluster`, contrato parametrizado, `create_app` sin Ray | `36cd4e5`, `990ebc3`, `b3542af`, `3d20c44`, `16751fa`, `14a6472` | **316 tests Python en verde** |
| Ray fuera de las dependencias | `013dc93` | `uv lock`; 290 tests en verde en ese punto |
| Esqueleto Go: `config`, `logx`, `ids`, `httpx`, `proto`, `service`; `meta`, `store` y `worker` responden `/healthz` | `67e2e9a` | tests Go con `-race` |
| Harness determinista: `clock` (real y manual) y `simnet` | `01d4c65` | 30 repeticiones con `-race` sin intermitencias |
| Runner Python `python -m storm.worker.run` | `71f1976` | 21 tests, uno con subproceso real |
| `nodeinit`: supervisor con PID, directorio de control y apagado ordenado | `06336f3` | 16 tests con procesos reales; 10 repeticiones con `-race` |
| `/healthz` y `create_node_app` en la API | `8e0d100` | tests |
| Imagen multi-etapa, compose de 5 nodos, `cluster_up.sh`, `build_image.sh` | `2247c9b`, `7e57bb7` | **construida y levantada: 5 nodos sanos** |
| Scripts de fallo F1, F2, F3, F4, F5, F6, F7, F16 | `491472e`, `bcc900a` | F1, F2, F3 (congelado), F4, F5, F6, F7 observados en el clúster |

Métricas: **63 tests Go en 9 paquetes** (~1 580 líneas de código y ~1 230 de tests) y **316 tests Python**.

## Decisiones tomadas

1. `JobService` de solo lectura: `meta` gobierna las transiciones por eventos del worker.
2. Si el clúster no acepta un job, **no se crea ninguno** (503 `submission_failed`). Cambia un detalle de la Fase 1 (antes quedaba un job `FAILED`); el código HTTP y el cuerpo son los mismos.
3. Reasignar un job `RUNNING` lo deja `RUNNING` con `attempt+1`; no existe `RUNNING→PENDING`.
4. `FakeCluster` vive en `src/` y es la **especificación ejecutable** de `meta`. Sus tests (`test_fake_cluster.py`) se trasladan al Go real en el Bloque 2.
5. `incarnation` la asigna `meta` (Raft); `job_id` lo genera el cliente; `attempt` lo sube `meta`.
6. Un `meta` que no es líder responde 503 `not_leader` con pista de líder (no redirige).
7. Go mínimo 1.22 (enrutado `"GET /ruta"`), solo stdlib. Puertos por proceso: `meta :7001`, `store :7002`, `worker :7003`, API `:8000`.
8. `nodeinit` sin reinicio por defecto; `STORM_NODEINIT_RESTART=on-failure` para demo.
9. La imagen se construye aparte (`scripts/build_image.sh`); `cluster_up.sh` solo comprueba que exista.
10. `tc netem` se ejecuta con el `tc` del host (`sudo nsenter`); la imagen auxiliar queda como alternativa (Docker Hub devolvió 403 para `alpine`).
11. La API de cada nodo corre con `STORM_API_BACKEND=fake` hasta el Bloque 5.

## Deudas (por orden de riesgo para el plazo)

| # | Deuda | Se cierra en |
|---|---|---|
| D1 | **Ninguna garantía distribuida está implementada en Go todavía.** `meta`, `store` y `worker` son esqueletos | Bloques 2-4 |
| D2 | `POST /v1/jobs` idempotente por `job_id` (mismo id y cuerpo ⇒ 200; cuerpo distinto ⇒ 409 `job_id_conflict`) está en el protocolo, pero el simulador responde error | Bloque 2 |
| D3 | Subida del dataset a `store` al registrarlo (supuesto b) sin implementar; `datasets/` sigue montado en cada nodo | Bloques 4-5 |
| D4 | F4 y el retraso de F3 solo degradan el tráfico que SALE de `eth0`; el que entra al nodo no se ve afectado | Bloque 6 |
| D5 | F16 mide la API y el simulador, no workers | Bloque 3 |
| D6 | `training_tasks.py` y `task_registry.py` son código muerto en producción | Bloque 3 |
| D7 | `scripts/huerfanos.py` y `docs/GUIA_DOCKER_FASE_1.md` describen la Fase 1 | Bloque 7 |
| D8 | Valores de `heartbeat_ms`, `lease_ms`, `max_attempts` y timeout de elección sin fijar | Bloques 2-3 |
| D9 | No hay CI; las pruebas se ejecutan a mano | Bloque 7 |
| D10 | Riesgo de memoria: 12,5 GB de topes sobre 15 GiB | siempre |

## Archivos tocados (resumen por área)

- **Go (nuevo):** `go.mod`, `cmd/{meta,store,worker,nodeinit}`, `internal/{clock,config,httpx,ids,logx,nodeinit,proto,service,simnet}`.
- **Python:** `src/storm/domain/job.py`, `application/interfaces/{cluster,worker_directory}.py`, `application/services/{job_service,worker_service}.py`, `infrastructure/cluster/fake_cluster.py`, `infrastructure/storage/{tables,sqlite_job_repository}.py`, `api/{app,settings,main}.py`, `api/schemas/jobs.py`, `worker/{trainer,run}.py`, `infrastructure/execution/training_tasks.py`. **Eliminados:** `executor.py`, `ray_executor.py`.
- **Infraestructura:** `Dockerfile`, `.dockerignore`, `.env.example`, `docker-compose.yml`, `scripts/{cluster_up,cluster_down,build_image}.sh`, `scripts/faults/*`.
- **Documentos:** `docs/{PROTOCOLO,DECISIONES,FICHA_BLOQUE_1,RESUMEN_BLOQUE_1,CONTEXTO_FASE2,IA_USO}.md`.

## Riesgos para el Bloque 2 (Raft propio)

1. Es el bloque más difícil y el más corto: **3 días (14 a 16 dic)**. Si hay que recortar, lo recortable es **InstallSnapshot** (el estado es pequeño y los experimentos son cortos), nunca la elección, la replicación, el WAL ni la recuperación.
2. Los tests de Raft con `simnet` deben escribirse **antes** que la lógica, y con semillas fijas.
3. La implementación debe ser dirigida por eventos y por el reloj inyectado, sin `time.Now()` ni goroutines libres, para que sea reproducible.
