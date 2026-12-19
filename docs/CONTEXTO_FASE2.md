# STORM — Contexto de trabajo para la Fase 2 (rediseño nativo)

> Documento vivo. Se pega (o adjunta) en cada chat de bloque. Al cerrar un bloque se actualizan las secciones 2, 3, 8, 9 y 12.
> Creado en el Bloque 0 (10 dic 2026). Base: repo en commit `ad0935a`, Fase 1 congelada (rama `ray-prototype`).
> **Actualizado en el cierre del Bloque 3 (19 dic 2026).** Trabajo en la rama `native-go-runtime`.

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

## 2. Estado real del repo (al cierre del Bloque 3)

- **Python 3.11** (FastAPI, SQLAlchemy/SQLite solo para tests y logs de inferencia, scikit-learn, pandas). **Ray ya no es dependencia.** 316 tests (a reconfirmar).
- Arquitectura por capas: `domain/` → `application/{interfaces,services}` → `infrastructure/` + `serving/` + `ml/` + `worker/` → `api/`. Raíz de composición única: `create_app(settings, cluster)`; `api/main.py` expone `create_node_app`.
- **Puerto del clúster en Python:** `ClusterPorts`. Hoy lo implementa `FakeCluster` (en memoria); en el Bloque 5, clientes HTTP. La API corre con `STORM_API_BACKEND=fake` **solo hasta el Bloque 5**.
- **Go (stdlib):** `go.mod`, `cmd/{meta,store,worker,nodeinit}`, `internal/{clock,config,httpx,ids,logx,nodeinit,proto,service,simnet,raft,meta,worker}`.
  - **`meta`:** grupo Raft propio de 5 réplicas (Bloque 2) + membresía y scheduling (Bloque 3): `register` con `incarnation` por Raft, `heartbeat`/`claim` como lecturas ReadIndex, `assign` automático, `expire`, `retire`, cola acotada (`queue_full`), fencing por `(attempt, incarnation)`.
  - **`worker`:** agente real (`internal/worker`): registro, latido, claim, autoexpiración, `revoke`, `started`/`commit`/`fail` con tiempos reales, subproceso Python con kill de grupo y `Pdeathsig`. **`store` sigue respondiendo solo `/healthz`.**
  - **Provisional (declarado):** `LocalSink` (artefacto en el disco del propio nodo, `replicas=[node_id]`) y `LocalDatasets` (lee `STORM_DATASETS_ROOT`). No son durables ante la pérdida del nodo. Se sustituyen en el Bloque 4 detrás de las mismas interfaces.
- **Infraestructura:** imagen `storm:native` (los binarios Go van **dentro** de la imagen: tras cambiar Go hay que `bash scripts/build_image.sh`); clúster de 5 nodos con `docker run` (2 CPU y 2,5 GB por nodo, sin reinicio automático); contenedores `storm-nX-1`, `meta` publicado en `900X`, API en `800X`; volúmenes `storm_nX-data`. `scripts/{build_image,cluster_up,cluster_down,cluster_fresh}.sh`, `scripts/faults/` (F1–F7, F16), `scripts/{smoke_worker.py,worker_logs.sh,run_campaign_b3.sh}` y `scripts/experiments/{meta,worker}_experiments.py`.
- **Runner de entrenamiento:** `python -m storm.worker.run` (PROTOCOLO §7), probado.

## 3. El corte: qué se queda y qué se sustituye

| Pieza actual | Destino |
|---|---|
| `ml/*`, `training_tasks`, `task_registry` | `ml/*` se queda en Python (se invoca como subproceso). `training_tasks`/`task_registry` son código muerto: **retirada sin confirmar** (comprobar con `git grep`) |
| `domain/*`, `domain/job_params.py` | Se quedan |
| `api/*`, `DatasetService`, `ModelService`, `InferenceService`, `InferenceStatsService` | Se quedan casi igual |
| `serving/JoblibModelLoader` | Se queda. Solo cambia el `ArtifactStore` que recibe |
| `JobService` | Hecho: solo lectura (las transiciones las gobierna `meta`) |
| `Executor` / `RayExecutor` | Retirados. Queda `list_workers` servida por la membresía |
| `Sqlite*Repository` (jobs, modelos, datasets) | Se sustituyen por `Remote*Repository` contra `meta` (**Bloque 5**) |
| `FilesystemArtifactStore` | Se sustituye por `RemoteArtifactStore` (cliente de `store`, RF=3) (**Bloque 4-5**) |
| `SqliteInferenceLogRepository` | Se mantiene **local por nodo**; estadísticas agregadas consultando a todos los nodos |
| `scripts/huerfanos.py` | Su función pasa al reconciliador de `meta`/`store` (**Bloque 4**) |

**Estado del corte tras el Bloque 3:** hecho el agente, la membresía y el scheduling. **Pendiente:** `store` y el reconciliador (B4), `Remote*Repository` y `RemoteArtifactStore` (B5), retirada de `training_tasks`/`task_registry`, alineación de `internal/proto` con el servidor.

## 4. Arquitectura objetivo

5 contenedores (nodos). Cada uno aloja 4 procesos independientes:

| Proceso | Lenguaje | Rol |
|---|---|---|
| `meta` | Go | Réplica de un grupo Raft propio (5 miembros, quórum 3). Máquina de estados: datasets, jobs, modelos, activo por nombre, membresía de workers, leases. WAL en disco local |
| `store` | Go | Blobs de datasets y artefactos con checksum. RF=3. Un artefacto es durable cuando hay 3 copias confirmadas **y** registradas por Raft |
| `worker` | Go + subproceso Python | Se registra y envía latidos. Ejecuta jobs con lease y token de `attempt`. Sube el artefacto, luego reporta `commit` |
| `api` | Python (FastAPI) | Sin estado propio. Cualquier nodo atiende. Resuelve el líder de `meta` y sirve inferencia |

| Responsabilidad de Ray | Quién la asume ahora |
|---|---|
| Scheduling | **Hecho (B3).** El líder de `meta` asigna al worker vivo con menos carga (empate por `node_id`) |
| `ObjectRef` en memoria (H1, H2) | **Hecho en `meta`:** `commit` es un comando Raft que crea el modelo y registra el artefacto |
| Estado perezoso (H4) | **Hecho (B3):** eventos del worker con tiempos reales |
| Reintentos | **Hecho (B3):** lease expirado ⇒ `attempt+1`; artefacto en `models/{job}/{attempt}/…`; el attempt viejo se rechaza (fencing) |
| Membresía y fallos (H3, H8) | **Hecho (B3):** latidos + lease (7 s) + autoexpiración del agente (5 s) |
| Huérfanos (H2) | Reconciliador (**B4**) |
| Serving | El puntero «modelo activo» vive en Raft; cualquier `api` carga el artefacto desde cualquier réplica (**B5**) |

**Omisiones justificables en el informe:** sin gossip/DHT, sin gRPC, sin autoscaling.

## 5. Análisis rápido de doble fallo

| Par de fallos | Qué debe ocurrir | Evidencia |
|---|---|---|
| 2 `meta` | Quedan 3 de 5: hay quórum | B2: 30 pruebas, exactamente una vez |
| 2 `worker` | Jobs en vuelo expiran lease y se reasignan; `max_attempts=3` cubre dos muertos y uno vivo | B3: un worker (P1, P2); dos simultáneos en tests unitarios |
| **Líder `meta` + worker con el job** | `attempt 2` tras elección + lease | **B3, P7: mediana 7,85 s, 1 modelo** |
| Nodo congelado | El agente se autoexpira y se re-registra | B3, P3 |
| 2 `store` / 2 nodos | Queda ≥1 copia de cada blob; el reparador restaura RF=3 | B4 |
| 2 `api` | El cliente prueba el siguiente endpoint | B5-B6 |

Límite honesto: un tercer fallo posterior no está cubierto.

## 6. Frontera Python ↔ Go

Todo por `net/http` + JSON, con token por rol. **Fijado en `docs/PROTOCOLO.md`** (manda sobre este resumen). Puertos por nodo: `meta :7001`, `store :7002`, `worker :7003`, API `:8000`. Todo proceso Go responde `GET /healthz` sin autenticación.

- **`api` → `meta`:** `POST/GET /v1/datasets`, `POST /v1/jobs` (idempotente por `id`), `GET /v1/jobs[/{id}]`, `GET /v1/models`, `POST /v1/models/{id}/activate`, `GET /v1/workers`, `GET /v1/status` (diagnóstico local, no contrato v1).
- **`worker` → `meta`:** `register` (con `nonce` y `slots`), `heartbeat`, `claim`, `started`, `commit`, `fail`. Todo lleva `(job_id, attempt)` e `incarnation`. **Nota:** `internal/proto/proto.go` está desalineado con el servidor; el agente usa tipos propios.
- **`api`/`worker` → `store`:** `PUT/GET/HEAD /v1/blobs/{key}` con checksum (**Bloque 4**).
- **`worker` (Go) → entrenamiento (Python):** subproceso `python -m storm.worker.run`, payload JSON por stdin, una línea JSON por stdout.

## 7. Cambios previstos en el código Python (1 a 5 hechos en el Bloque 1; el 6 sigue pendiente)

6. **Datasets:** al registrar, el `api` sube el fichero a `store` (RF=3) y el dataset pasa a leerse desde allí. Mantiene «registro por ruta relativa» y elimina el SPOF de `datasets/`. Hoy los workers leen `datasets/` del disco del nodo (provisional).

## 8. Decisiones y supuestos

**Fijados** (confirmados por el estudiante): ML y resto del código Python se quedan en Python; no se crea repo nuevo; almacenamiento local con ficheros propios y WAL; 5 nodos.

**Fijados en el Bloque 1 y 2** (ver `docs/DECISIONES.md`): rama `native-go-runtime`; ciclo v1 sin `RUNNING→PENDING`; `job_id` generado por el cliente; Raft propio (latido 100 ms, elección [500, 1000) ms, RPC 300 ms, CheckQuorum 500 ms); CP en partición; lecturas ReadIndex; WAL propio; Pre-Vote y snapshots diferidos; `docker compose` prohibido.

**Fijados en el Bloque 3** (ver `docs/WORKERS.md` y `docs/DECISIONES.md`): `heartbeat_ms` 1000, `lease_ms` 7000, `worker_self_ms` 5000 (`self < lease`), `claim_poll_ms` 500, `sched_tick_ms` 200, `max_attempts` 3, `retire_ms` 300 000, `max_queue` 16, `slots` 1; `incarnation` por Raft con `nonce`; scheduling «menos carga primero, empate por `node_id`»; cola acotada con 503 `queue_full`; `Pdeathsig` en el runner; `HTTPMeta` sin pista de líder.

**Pendientes de decisión:** lecturas de `meta` para inferencia (B5); forma de la escritura RF=3 y de la reparación (B4).

**A consultar al profesor** (no bloquea): (1) ¿se acepta `api` en Python y entrenamiento en subproceso Python, siendo toda la coordinación distribuida código propio en Go? (2) ¿se acepta la subida del dataset a `store` en el registro?

## 9. Bloques

| Bloque | Contenido | Límite | Conferencias |
|---|---|---|---|
| 0 | Plan y contexto — **cerrado** | 10 dic | — |
| 1 | Cimientos y frontera — **cerrado 11 dic** | 13 dic | m00, m02, m05 |
| 2 | `meta`: Raft propio y máquina de estados — **cerrado 15 dic** | 16 dic | m09, m06, m08 |
| 3 | Workers y scheduling — **cerrado 19 dic** | 19 dic | m07, m03, m04 |
| 4 | `store`: RF=3, escritura atómica, checksums, commit del artefacto, reparación, reconciliación de huérfanos, datasets replicados | 22 dic | m08, m11, m07 |
| 5 | Integración Python real: `Remote*Repository` y `RemoteArtifactStore`, cliente con lista de endpoints, serving, estadísticas agregadas, tokens | 25 dic | m15, m04 |
| 6 | Dos fallos, partición y heal, duplicados, respuesta perdida, sobrecarga; tests públicos | 28 dic | m07, m12 |
| 7 | Harness de campaña (F0–F18 aplicables), registro experimental, instrumentación Ray/nativo, informe, declaración de IA, ficha de defensa | 31 dic | — |

## 10. Qué subir a cada chat nuevo

1. El prompt de apertura (`docs/PROMPT_BLOQUE_N.md`, lo genera el bloque anterior).
2. Este documento actualizado, `Orientacion.md` y `Metodologia.md`.
3. `docs/PROTOCOLO.md`, `docs/DECISIONES.md` y `docs/WORKERS.md`.
4. Las conferencias indicadas en la tabla.
5. El paquete de código que genera `bash scripts/bundle_bloque_N.sh`.
6. `FASE1.md` solo si el bloque lo pide. `EXPERIMENTOS_FASE_1.md` en 3 y 7.

## 11. Hallazgos de Fase 1 que son requisitos de diseño

H1 tarea atada al driver → job sobrevive a cualquier proceso salvo el worker. H2 resultado terminado perdido al reiniciar → commit durable por Raft. H3 fallo de tarea ≠ fallo de membresía → distinguir señales. H4 estado perezoso → eventos y tiempos reales. H5 texto de error filtrado → códigos propios. H6/H7 reparto y penalización por saturación → política explícita y línea base. H8 muertos acumulados → membresía que retira. H9 sin artefacto parcial → «persistir antes, commit después». H10 re-registro automático del worker. **Estado: H1–H8 y H10 resueltos en B1–B3; H2 completo exige el reconciliador (B4).**

## 12. Estado

- Bloques 0, 1 y 2: cerrados.
- **Bloque 3: cerrado (19 dic).** Ver `docs/RESUMEN_BLOQUE_3.md`, `docs/FICHA_BLOQUE_3.md`, `docs/WORKERS.md`, `docs/EXPERIMENTOS_BLOQUE_3.md` y `docs/DECISIONES.md`.
- Bloque 4: pendiente de abrir (`store`; límite 22 dic).
