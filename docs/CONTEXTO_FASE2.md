# STORM — Contexto de trabajo para la Fase 2 (rediseño nativo)

> Documento vivo. Se pega (o adjunta) en cada chat de bloque. Al cerrar un bloque se actualizan las secciones 9 y 10.
> Creado en el Bloque 0 (10 dic 2026). Base: repo en commit `ad0935a`, Fase 1 congelada (rama `ray-prototype`).
> **Actualizado durante el cierre del Bloque 2 (15 dic 2026).** Trabajo en la rama `native-go-runtime`.

## 1. Reglas del juego (no negociables)

| Regla | Consecuencia |
|---|---|
| Ray queda prohibido como dependencia runtime | La parte distribuida se reescribe en Go. El resto del código se conserva |
| Prohibida toda librería que oculte una operación distribuida | Sin librerías de Raft, etcd, bases replicadas, service discovery. Solo stdlib de Go + serialización |
| Nivel 2: el sistema sigue funcionando con **dos fallos simultáneos** | Dos procesos, dos nodos, o un proceso y un nodo distintos. Un nodo caído arrastra todos sus procesos |
| Contrato observable v1 congelado | Mismas rutas, ciclo `PENDING→RUNNING→SUCCEEDED\|FAILED`, un modelo activo por nombre, rollback con `deploy`, errores `{"error","detail"}`. Solo mejoras de FASE1 §4.7: tiempos reales, campo `worker`, errores normalizados |
| Defensa individual | Cada bloque cierra con una ficha de defensa (invariantes, dónde vive cada garantía, predicción ante cada fallo) |
| Entrega del informe de arquitectura | **1 ene 2027, 23:59 UTC−04:00** |
| **Prohibido `docker compose`** (el profesor) | Todo se orquesta con `docker run`/`docker network` desde `scripts/cluster_env.sh`; los nodos se resuelven por `--network-alias nX` |
| Terminología | Nuestras unidades son **BLOQUES**. "Fase 1/2/3" son solo las del curso |

Dudas sobre una dependencia: se consulta al profesor; sin respuesta, es no.

## 2. Estado real del repo (al cierre del Bloque 2)

- **Python 3.11** (FastAPI, SQLAlchemy/SQLite solo para tests y logs de inferencia, scikit-learn, pandas). **Ray ya no es dependencia.** **316 tests**.
- Arquitectura por capas: `domain/` → `application/{interfaces,services}` → `infrastructure/` + `serving/` + `ml/` + `worker/` → `api/`. Raíz de composición única: `create_app(settings, cluster)` en `api/app.py`; `api/main.py` expone `create_node_app` (fábrica para uvicorn).
- **Puerto del clúster en Python:** `ClusterPorts` (datasets, jobs, modelos, artefactos, workers). Hoy lo implementa `FakeCluster` (en `src/`, estado en memoria, semántica atómica de `meta`); en el Bloque 5, clientes HTTP.
- **Go (stdlib):** `go.mod`, `cmd/{meta,store,worker,nodeinit}`, `internal/{clock,config,httpx,ids,logx,nodeinit,proto,service,simnet,raft,meta}`. **`meta` es un grupo Raft propio de 5 réplicas** (elección, replicación, WAL, ReadIndex, CheckQuorum) con la máquina de estados de datasets, jobs y modelos; probado en `simnet` y en el clúster real. `store` y `worker` **siguen respondiendo solo `/healthz`**. `go test -race -short ./...` verde.
- **Infraestructura:** imagen `storm:native` (multi-etapa Go + Python), clúster de 5 nodos con `docker run` (2 CPU y 2,5 GB por nodo, sin reinicio automático; definiciones en `scripts/cluster_env.sh`), `scripts/{build_image,cluster_up,cluster_down}.sh`, `scripts/faults/` (F1, F2, F3, F4, F5, F6, F7, F16).
- **Runner de entrenamiento:** `python -m storm.worker.run` (PROTOCOLO §7), probado.

## 3. El corte: qué se queda y qué se sustituye

| Pieza actual | Destino |
|---|---|
| `ml/*`, `training_tasks`, `task_registry` | **Se quedan en Python.** Se invocan como subproceso desde el worker Go (ver §6) |
| `domain/*`, `domain/job_params.py` | Se quedan. Retoques pequeños en §7 |
| `api/*` (rutas, esquemas, errores), `DatasetService`, `ModelService`, `InferenceService`, `InferenceStatsService` | Se quedan casi igual |
| `serving/JoblibModelLoader` | Se queda. Solo cambia el `ArtifactStore` que recibe |
| `JobService` | **Cambia de forma.** Deja de sincronizar contra un executor (§7) |
| `Executor` / `RayExecutor` | Se retira. Queda solo la consulta de workers (`list_workers`) servida por la membresía del clúster |
| `SqliteJobRepository`, `SqliteModelRepository`, `SqliteDatasetRepository` | Se sustituyen por clientes `Remote*Repository` que hablan con `meta` (Go, Raft) |
| `FilesystemArtifactStore` | Se sustituye por `RemoteArtifactStore` (cliente de `store`, RF=3). Misma interfaz |
| `SqliteInferenceLogRepository` | Se mantiene **local por nodo**. Las estadísticas se agregan consultando a todos los nodos (consistencia eventual declarada) |
| `scripts/cluster_up.sh`, Dockerfile | Se reescriben (`docker run` de 5 nodos, build multi-etapa Go + Python) |
| `scripts/huerfanos.py` | Su función pasa al reconciliador de `meta` |

Lo nuevo en Go: `meta` (Raft + máquina de estados), `store` (blobs replicados), `worker` (agente), `nodeinit` (arranque de procesos en el nodo).

**Estado del corte tras el Bloque 1:** hecho `JobService` de solo lectura, `Job` con `attempt`/`worker`/`error_code`, `FakeCluster`, `WorkerDirectory`, contrato parametrizado, `create_app` sin Ray, Dockerfile y clúster por `docker run`, `nodeinit`, runner, scripts de fallo, retirada de `Executor` y `RayExecutor`. **Pendiente:** `Remote*Repository` y `RemoteArtifactStore` (Bloque 5), `store` (Bloque 4), agente `worker` y reconciliador (Bloques 3-4); `training_tasks`/`task_registry` son código muerto hasta su retirada (Bloque 3).

## 4. Arquitectura objetivo

5 contenedores (nodos). Cada uno aloja 4 procesos independientes, para que "fallo de proceso" y "fallo de nodo" sean casos distintos:

| Proceso | Lenguaje | Rol |
|---|---|---|
| `meta` | Go | Réplica de un grupo Raft propio (5 miembros, quórum 3). Máquina de estados: datasets, jobs, modelos, activo por nombre, membresía de workers, leases. WAL y snapshots en disco local (ficheros propios) |
| `store` | Go | Blobs de datasets y artefactos con checksum. RF=3. Un artefacto es durable cuando hay 3 copias confirmadas **y** registradas por Raft |
| `worker` | Go + subproceso Python | Se registra y envía heartbeats. Ejecuta jobs con lease y token de `attempt`. Sube el artefacto a `store`, luego reporta `CommitResult` |
| `api` | Python (FastAPI existente) | Sin estado propio. Cualquier nodo atiende. Resuelve el líder de `meta` (lista de endpoints, redirección) y sirve inferencia |

**Por qué 5 nodos:** Raft con 5 réplicas tolera 2 caídas. Con RF=3, tras perder 2 nodos queda al menos una copia de cada blob.

| Responsabilidad de Ray | Quién la asume ahora |
|---|---|
| Scheduling | El líder de `meta` asigna jobs a workers vivos (política explícita: menos carga primero) |
| `ObjectRef` en memoria (H1, H2) | `CommitResult(job_id, attempt, checksum, réplicas)` aplicado por Raft con compare-and-set. Idempotente |
| Estado perezoso (H4) | Transiciones por eventos del worker, con tiempos reales |
| Reintentos | Lease expirado ⇒ reasignación con `attempt+1`. Artefacto en `models/{job_id}/{attempt}/…`. El primer commit gana; los de attempts antiguos se rechazan (fencing) |
| Membresía y fallos (H3, H8) | Heartbeats + leases en Raft. Timeouts justificados. Los muertos se retiran |
| Huérfanos (H2) | Reconciliador: un blob sin commit se promueve o se limpia |
| Serving | El puntero "modelo activo" vive en Raft. Cualquier `api` carga el artefacto desde cualquier réplica |

**Omisiones justificables en el informe:** sin gossip/DHT (5 nodos con membresía estática), sin gRPC (HTTP+JSON basta y evita dudas de dependencias), sin autoscaling.

## 5. Análisis rápido de doble fallo (a refinar en bloques 2-6)

| Par de fallos | Qué debe ocurrir |
|---|---|
| 2 `meta` (procesos o nodos) | Quedan 3 de 5: hay quórum. Si cae el líder, elección |
| 2 `store` / 2 nodos | Queda ≥1 copia de cada blob. Escrituras nuevas: 3 de 3 nodos vivos disponibles. El reparador restaura RF=3 |
| 2 `worker` | Los jobs en vuelo expiran lease y se reasignan |
| 2 `api` | El cliente prueba el siguiente endpoint |
| Combinaciones mixtas | Las cubre lo anterior porque los roles son independientes. Excepción a vigilar: nodo con `meta` líder + `store` que guardaba una copia pendiente de commit |
| Un nodo + un proceso de otro nodo | Mismo razonamiento; probar el par más peligroso: líder `meta` y worker con el job en curso |

Límite honesto: un tercer fallo posterior no está cubierto. La tolerancia es a **dos simultáneos**.

## 6. Frontera Python ↔ Go

Todo por `net/http` + JSON, con token por rol. **Fijado en el Bloque 1 en `docs/PROTOCOLO.md`** (manda sobre este resumen). Puertos por nodo: `meta :7001`, `store :7002`, `worker :7003`, API `:8000`. Todo proceso Go responde `GET /healthz` sin autenticación (solo prueba que está vivo):

- **`api` → `meta`:** `POST/GET /v1/datasets`, `POST /v1/jobs` (idempotente por `id` generado en el cliente), `GET /v1/jobs[/{id}]`, `GET /v1/models`, `POST /v1/models/{id}/activate`, `GET /v1/workers`. Un `meta` que no es líder responde con el líder o reenvía.
- **`worker` → `meta`:** `register`, `heartbeat`, `claim` (recibe job + `attempt` + lease), `started`, `commit`, `fail`. Todo lleva `(job_id, attempt)`.
- **`api`/`worker` → `store`:** `PUT/GET/HEAD /blobs/{key}` con checksum; el cliente elige réplicas y el commit registra dónde quedó.
- **`worker` (Go) → entrenamiento (Python):** subproceso `python -m storm.worker.run` con payload JSON por stdin; el agente deja el dataset materializado en una caché local (`STORM_DATASETS_ROOT`), el subproceso escribe el modelo en un directorio temporal y devuelve métricas por stdout; el agente lo sube a `store`. Si el lease se pierde, el agente mata el subproceso.

## 7. Cambios previstos en el código Python (**1 a 5 hechos en el Bloque 1**; el 6 sigue pendiente)

1. **`JobService` (opción B, recomendada):** las transiciones las gobierna `meta` por eventos. `create_job` valida (dataset, algoritmo, params) y llama a `jobs.add`; `get_job`/`list_jobs` solo leen. Desaparecen `_sync`, `_ensure_model` y `_strip_ansi`. El modelo lo crea `meta` dentro del mismo comando Raft que marca `SUCCEEDED` (resuelve H2 por construcción).
   - Opción A (descartada salvo urgencia): conservar `_sync` y adaptar `Executor`. Deja dos fuentes de verdad y no arregla H4.
2. **`Job`:** añadir `attempt`, `worker`, `error_code`; `start(at)`/`succeed(at)`/`fail(at)` aceptan el instante real. `execution_id` pasa a ser el propio `job_id`.
3. **`ModelRepository`/`JobRepository`/`DatasetRepository`:** las interfaces no cambian. La semántica atómica (`create` asigna versión y activa, `update_if_status` es CAS) pasa a ser comandos Raft.
4. **Tests de contrato:** parametrizar los tests `test_sqlite_*` para que corran también contra los `Remote*Repository` (con un `FakeCluster` en memoria antes de tener Go).
5. **Errores normalizados:** `error_code` estable en el job; el texto libre deja de ser parte del contrato.
6. **Datasets:** al registrar, el `api` sube el fichero a `store` (RF=3) y el dataset pasa a leerse desde allí. Mantiene "registro por ruta relativa" (aprobado en Fase 1) y elimina el SPOF de `datasets/`.

## 8. Decisiones y supuestos

**Fijados** (confirmados por el estudiante):
- ML y resto del código Python **se quedan en Python**; no se crea repo nuevo.
- Almacenamiento local: **ficheros propios con WAL** (sin bbolt, SQLite ni equivalentes para el estado de Raft).
- 5 nodos, siempre que se cumpla doble tolerancia tanto a nodos como a procesos.

**Fijados en el Bloque 2** (ver `docs/DECISIONES.md`): Raft propio con latido 100 ms, elección [500, 1000) ms, RPC 300 ms, CheckQuorum 500 ms; CP en partición; lecturas ReadIndex; WAL propio; Pre-Vote y snapshots diferidos; `docker compose` prohibido (se usa `docker run`).

\1
- Transporte `net/http` + JSON. Seguridad mínima explícita: tokens por rol (cliente, worker, nodo).
- Lecturas de `meta`: linealizables para jobs y modelos; para inferencia se evaluará lectura con lease de líder (decidir en el Bloque 2).
- Límites por nodo: 2 CPU y ~2,5 GB (5 nodos caben en 15 GiB).
- `nodeinit`: arranca los 4 procesos del nodo **sin reinicio automático** en modo experimento, para que un kill sea un fallo real.

**Fijados en el Bloque 1** (ver `docs/DECISIONES.md`):
- Rama de trabajo `native-go-runtime`; la Fase 1 queda en `ray-prototype`. `main` no se toca hasta que el sistema nativo esté completo.
- Si el clúster no acepta un job, **no se crea ninguno** (503 `submission_failed`).
- Reasignar un job `RUNNING` lo deja `RUNNING` con `attempt+1`; no existe `RUNNING→PENDING`.
- `FakeCluster` es la **especificación ejecutable** de `meta`; sus tests (`test_fake_cluster.py`) pasan al Go en el Bloque 2.
- `incarnation` la asigna `meta`; `job_id` lo genera el cliente; un `meta` no líder responde 503 `not_leader` con pista de líder.
- La API corre con `STORM_API_BACKEND=fake` **solo hasta el Bloque 5**.

**A consultar al profesor** (no bloquea):
1. ¿Se acepta `api` en Python y entrenamiento en subproceso Python, siendo toda la coordinación distribuida código propio en Go?
2. ¿Se acepta la subida del dataset a `store` en el registro?

## 9. Bloques

| Bloque | Contenido | Límite | Conferencias |
|---|---|---|---|
| 0 | Plan y contexto (este documento) — **cerrado** | 10 dic | — |
| 1 | Cimientos y frontera: refactor Python (§7, con `FakeCluster`), esqueleto Go, protocolo, build multi-etapa, clúster de 5 nodos, `nodeinit`, inyección de fallos, harness determinista de Go (reloj y red simulables) | 13 dic | m00, m02, m05 — **cerrado 11 dic** |
| 2 | `meta`: Raft propio, máquina de estados, CAS, lecturas linealizables, tests con red simulada y en el clúster real (**snapshots recortados**) | 16 dic | m09, m06, m08 — **cerrado 15 dic** |
| 3 | Workers y scheduling: registro, heartbeats, leases, asignación, `attempt` + fencing, eventos, runner Python, backpressure | 19 dic | m07, m03, m04 |
| 4 | `store`: RF=3, escritura atómica, checksums, commit del artefacto, reparación, reconciliación de huérfanos, datasets replicados | 22 dic | m08, m11, m07 |
| 5 | Integración Python real: `Remote*Repository` y `RemoteArtifactStore` contra Go, cliente con lista de endpoints, serving, estadísticas agregadas, tokens | 25 dic | m15, m04 |
| 6 | Dos fallos, partición y heal, duplicados, respuesta perdida, sobrecarga; tests públicos | 28 dic | m07, m12 |
| 7 | Harness de campaña (F0–F18 aplicables), registro experimental, instrumentación Ray/nativo, informe, declaración de IA, ficha de defensa | 31 dic | — |

## 10. Qué subir a cada chat nuevo

1. El prompt de apertura (`docs/PROMPT_BLOQUE_N.md`, lo genera el bloque anterior).
2. Este documento actualizado, `Orientacion.md` y `Metodologia.md`.
3. `docs/PROTOCOLO.md` y `docs/DECISIONES.md` (desde el Bloque 2).
4. Las conferencias indicadas en la tabla (HTML o Markdown).
5. El paquete de código que genera `bash scripts/bundle_bloque_N.sh` (lista exacta en el prompt).
6. `FASE1.md` solo si el bloque lo pide (3). `EXPERIMENTOS_FASE_1.md` en 3 y 7.

## 11. Hallazgos de Fase 1 que son requisitos de diseño

H1 tarea atada al driver → job sobrevive a cualquier proceso salvo el worker. H2 resultado terminado perdido al reiniciar → commit durable por Raft. H3 fallo de tarea ≠ fallo de membresía → distinguir señales. H4 estado perezoso → eventos y tiempos reales. H5 texto de error filtrado → códigos propios. H6/H7 reparto y penalización por saturación → política explícita y línea base. H8 muertos acumulados → membresía que retira. H9 sin artefacto parcial → mantener "persistir antes, commit después". H10 re-registro automático del worker.

## 12. Estado

- Bloque 0: cerrado.
- **Bloque 1: cerrado (11 dic).** Ver `docs/RESUMEN_BLOQUE_1.md`, `docs/FICHA_BLOQUE_1.md` y `docs/DECISIONES.md`.
- **Bloque 2: cerrado (15 dic).** Ver `docs/RESUMEN_BLOQUE_2.md`, `docs/FICHA_BLOQUE_2.md`, `docs/RAFT.md`, `docs/EXPERIMENTOS_BLOQUE_2.md` y `docs/DECISIONES.md`.
- Bloque 3: pendiente de abrir (workers, leases, scheduling, fencing; límite 19 dic).
