# STORM — Contexto de trabajo para la Fase 2 (rediseño nativo)

> Documento vivo. Se pega (o adjunta) en cada chat de bloque. Al cerrar un bloque se actualizan las secciones 2, 3, 8, 9 y 12.
> Creado en el Bloque 0 (10 dic 2026). Base: repo en commit `ad0935a`, Fase 1 congelada (rama `ray-prototype`).
> **Actualizado en el cierre del Bloque 4 (20 dic 2026).** Trabajo en la rama `native-go-runtime`.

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

## 2. Estado real del repo (al cierre del Bloque 4)

- **Python 3.11** (FastAPI, SQLAlchemy/SQLite solo para tests y logs de inferencia, scikit-learn, pandas). **Ray ya no es dependencia.** 316 tests (a reconfirmar).
- Arquitectura por capas: `domain/` → `application/{interfaces,services}` → `infrastructure/` + `serving/` + `ml/` + `worker/` → `api/`. Raíz de composición única: `create_app(settings, cluster)`; `api/main.py` expone `create_node_app`.
- **Puerto del clúster en Python:** `ClusterPorts`. Hoy lo implementa `FakeCluster` (en memoria); en el Bloque 5, clientes HTTP. La API corre con `STORM_API_BACKEND=fake` **solo hasta el Bloque 5**.
- **Go (stdlib):** `go.mod`, `cmd/{meta,store,worker,nodeinit,blobctl}`, `internal/{clock,config,httpx,ids,logx,nodeinit,proto,service,simnet,raft,meta,worker,store,blobclient}`.
  - **`meta`:** Raft propio de 5 réplicas (B2) + membresía y scheduling (B3) + **réplicas de blobs (B4):** `min_replicas` en `commit` y datasets (I4), `Dataset.Replicas`, comando `set_replicas` (CAS), **reparador y reconciliador de huérfanos en el líder** (`internal/meta/repair.go`: `PlanRepair`/`PlanOrphans` puros, bucle con gracia 5 s, modo rápido `Busy` 200 ms, orden por riesgo), `HTTPStores` (cliente de `store`).
  - **`store` (B4):** blobs inmutables con cabecera-checksum de 83 bytes, publicación con `link(2)`, lectura verificada y cuarentena de corruptos; rutas PUT/GET/HEAD/DELETE `/v1/blobs/{key...}`, `POST /v1/pull/{key...}`, `GET /v1/inventory`; matriz de roles. Detalle: `docs/STORE.md` y `docs/PROTOCOLO.md` §12.
  - **`worker`:** agente real (B3) con `StoreSink` y `StoreDatasets` (B4) sobre `internal/blobclient` (RF=3 exacto, candidatos por rendezvous, lectura verificada, caché por contenido). Subproceso Python con kill de grupo y `Pdeathsig`.
  - **`blobctl` (B4):** `put|get|ls|seed-dataset`, dentro de la imagen como `storm-blobctl`. **Equivalente Go temporal del `api` de Python:** el Bloque 5 lo sustituye.
  - **Código muerto:** `LocalSink` y `LocalDatasets` ya no se usan.
- **Infraestructura:** imagen `storm:native` (los binarios Go van **dentro**: tras cambiar Go hay que `bash scripts/build_image.sh`); clúster de 5 nodos con `docker run` (2 CPU y 2,5 GB por nodo, sin reinicio automático); contenedores `storm-nX-1`, `meta` publicado en `900X`, API en `800X`; `store` y `worker` **no** se publican al host (se accede con `docker exec`); volúmenes `storm_nX-data`; `datasets/` montado de solo lectura en `/seed/datasets`; caché de datasets del worker en `/data/dscache`. `cluster_env.sh` **fija** `STORM_WORKER_*`, `STORM_META_*` y `STORM_STORE_*` en los 5 nodos. Scripts: `{build_image,cluster_up,cluster_down,cluster_fresh}.sh`, `scripts/faults/` (F1–F7, F16), `scripts/{smoke_worker.py,worker_logs.sh,run_campaign_b3.sh,run_campaign_b4.sh}`, `scripts/experiments/{meta,worker,store}_experiments.py`.
- **Runner de entrenamiento:** `python -m storm.worker.run` (PROTOCOLO §7), probado.

## 3. El corte: qué se queda y qué se sustituye

| Pieza actual | Destino |
|---|---|
| `ml/*`, `training_tasks`, `task_registry` | `ml/*` se queda en Python (se invoca como subproceso). `training_tasks`/`task_registry` **no dependen de Ray** (se comprobó con `git grep`); solo se usan entre sí y en sus tests: retirada o conservación a decidir en B5 |
| `domain/*`, `domain/job_params.py` | Se quedan |
| `api/*`, `DatasetService`, `ModelService`, `InferenceService`, `InferenceStatsService` | Se quedan casi igual |
| `serving/JoblibModelLoader` | Se queda. Solo cambia el `ArtifactStore` que recibe |
| `JobService` | Hecho: solo lectura (las transiciones las gobierna `meta`) |
| `Executor` / `RayExecutor` | Retirados. Queda `list_workers` servida por la membresía |
| `Sqlite*Repository` (jobs, modelos, datasets) | Se sustituyen por `Remote*Repository` contra `meta` (**Bloque 5**) |
| `FilesystemArtifactStore` | Se sustituye por `RemoteArtifactStore` (cliente de `store`, RF=3, mismo algoritmo que `internal/blobclient`) (**Bloque 5**) |
| `SqliteInferenceLogRepository` | Se mantiene **local por nodo**; estadísticas agregadas consultando a todos los nodos |
| `scripts/huerfanos.py` | **Hecho en B4:** su función es el reconciliador de `meta`. El script puede retirarse |
| Subida de datasets | **B4:** `blobctl seed-dataset` (Go). **B5:** el `api` de Python sube a 3 `store` y registra con `replicas` |

**Estado del corte tras el Bloque 4:** hecho el agente, la membresía, el scheduling, `store`, el reparador y el reconciliador. **Pendiente:** `Remote*Repository` y `RemoteArtifactStore` (B5), alineación de `internal/proto` con el servidor (deuda de B4), retirada de código muerto (`LocalSink`, `LocalDatasets`, `training_tasks`, `task_registry`).

## 4. Arquitectura objetivo

5 contenedores (nodos). Cada uno aloja 4 procesos independientes:

| Proceso | Lenguaje | Rol |
|---|---|---|
| `meta` | Go | Réplica de un grupo Raft propio (5 miembros, quórum 3). Máquina de estados: datasets, jobs, modelos, activo por nombre, membresía de workers, leases, **registro de réplicas de blobs**. WAL en disco local. En el líder: scheduler, reparador y reconciliador |
| `store` | Go | Blobs de datasets y artefactos con checksum. RF=3. Un artefacto es durable cuando hay 3 copias confirmadas **y** registradas por Raft |
| `worker` | Go + subproceso Python | Se registra y envía latidos. Ejecuta jobs con lease y token de `attempt`. Sube el artefacto a 3 `store`, luego reporta `commit` |
| `api` | Python (FastAPI) | Sin estado propio. Cualquier nodo atiende. Resuelve el líder de `meta` y sirve inferencia |

| Responsabilidad de Ray | Quién la asume ahora |
|---|---|
| Scheduling | **Hecho (B3).** El líder de `meta` asigna al worker vivo con menos carga (empate por `node_id`) |
| `ObjectRef` en memoria (H1, H2) | **Hecho (B2-B4):** `commit` es un comando Raft que crea el modelo y registra el artefacto con ≥3 réplicas |
| Estado perezoso (H4) | **Hecho (B3):** eventos del worker con tiempos reales |
| Reintentos | **Hecho (B3):** lease expirado ⇒ `attempt+1`; artefacto en `models/{job}/{attempt}/…`; fencing |
| Membresía y fallos (H3, H8) | **Hecho (B3):** latidos + lease (7 s) + autoexpiración del agente (5 s) |
| Huérfanos (H2) | **Hecho (B4):** reconciliador en el líder de `meta` (limpiar, nunca promover) |
| Reparación de réplicas | **Hecho (B4):** reparador en el líder; gracia 5 s desde el primer fallo; CAS |
| Serving | El puntero «modelo activo» vive en Raft; cualquier `api` carga el artefacto desde cualquier réplica (**B5**) |

**Omisiones justificables en el informe:** sin gossip/DHT, sin gRPC, sin autoscaling, sin scrub ni recolección de excedentes.

## 5. Análisis rápido de doble fallo

| Par de fallos | Qué debe ocurrir | Evidencia |
|---|---|---|
| 2 `meta` | Quedan 3 de 5: hay quórum | B2: 30 pruebas, exactamente una vez |
| 2 `worker` | Jobs en vuelo expiran lease y se reasignan; `max_attempts=3` cubre dos muertos y uno vivo | B3: un worker (P1, P2); dos simultáneos en tests unitarios |
| Líder `meta` + worker con el job | `attempt 2` tras elección + lease | B3, P7: mediana 7,85 s, 1 modelo |
| Nodo congelado | El agente se autoexpira y se re-registra | B3, P3 |
| **2 `store`** | Queda ≥1 copia; reparación a los 2 nodos libres; un job nuevo termina en los 3 `store` vivos | **B4, R2:** 6,5–8,1 s; 10/10 jobs nuevos en los 3 vivos |
| **2 nodos / nodo + `store`** | Quórum 3/5; el nuevo líder reinicia la gracia; reparación a los supervivientes | **B4, R3/R4:** 7,1–8,5 s; lecturas 100 % |
| 2 `api` | El cliente prueba el siguiente endpoint | B5-B6 |

Límite honesto: un tercer fallo posterior no está cubierto; con ≥3 `store` caídos no se crean artefactos nuevos (`artifact_upload_failed`).

## 6. Frontera Python ↔ Go

Todo por `net/http` + JSON, con token por rol. **Fijado en `docs/PROTOCOLO.md`** (manda sobre este resumen; §11 y §12 son las enmiendas de B3 y B4). Puertos por nodo: `meta :7001`, `store :7002`, `worker :7003`, API `:8000`. Todo proceso Go responde `GET /healthz` sin autenticación.

- **`api` → `meta`:** `POST/GET /v1/datasets` (con `replicas`), `POST /v1/jobs` (idempotente por `id`), `GET /v1/jobs[/{id}]`, `GET /v1/models` (incluye `artifact.replicas`), `POST /v1/models/{id}/activate`, `GET /v1/workers`, `GET /v1/status` (diagnóstico local, no contrato v1).
- **`worker` → `meta`:** `register` (con `nonce` y `slots`), `heartbeat`, `claim`, `started`, `commit` (≥3 réplicas distintas), `fail`.
- **`api`/`worker` → `store`:** `PUT/GET/HEAD /v1/blobs/{key...}` con checksum; `DELETE`, `POST /v1/pull/{key...}` y `GET /v1/inventory` solo para el rol `node`. Matriz de roles en `PROTOCOLO.md` §12.1.
- **`worker` (Go) → entrenamiento (Python):** subproceso `python -m storm.worker.run`, payload JSON por stdin, una línea JSON por stdout.

## 7. Cambios previstos en el código Python (1 a 5 hechos en el Bloque 1; el 6 sigue pendiente)

6. **Datasets:** al registrar, el `api` sube el fichero a `store` (RF=3) y registra con `replicas`; mantiene «registro por ruta relativa» como etiqueta lógica. **El lado Go está hecho (B4); falta el cliente Python (B5).** Hoy los datasets se siembran con `blobctl`.

## 8. Decisiones y supuestos

**Fijados** (confirmados por el estudiante): ML y resto del código Python se quedan en Python; no se crea repo nuevo; almacenamiento local con ficheros propios y WAL; 5 nodos.

**Fijados en los Bloques 1 a 3** (ver `docs/DECISIONES.md`, `docs/WORKERS.md`): rama `native-go-runtime`; ciclo v1 sin `RUNNING→PENDING`; `job_id` del cliente; Raft propio (latido 100 ms, elección [500, 1000) ms); CP en partición; lecturas ReadIndex; WAL propio; `docker compose` prohibido; `heartbeat_ms` 1000, `lease_ms` 7000, `worker_self_ms` 5000, `max_attempts` 3, `max_queue` 16, `slots` 1; `incarnation` por Raft; scheduling «menos carga primero».

**Fijados en el Bloque 4** (ver `docs/STORE.md`, `docs/DECISIONES.md` «Actualización del Bloque 4»): RF=3 exacto y `min_replicas`=3; contenido inmutable + registro por Raft; cabecera-checksum dentro del fichero; reparador y reconciliador en el líder de `meta`; limpiar, nunca promover; gracia 5 s medida por el líder, reinicio al cambiar de líder; `Parallel`=2 + `Busy` 200 ms + orden por riesgo; huérfanos a los 30 s (datasets 10 min); matriz de roles de `store`; `fail artifact_upload_failed` si no hay 3 confirmaciones en 30 s; datasets por `blobctl` hasta el B5.

**Pendientes de decisión:** lecturas de `meta` para inferencia (B5: ReadIndex vs lease vs seguidor); alineación de `internal/proto`; retirada del código muerto; recolección de excedentes y del caché de datasets.

**A consultar al profesor** (no bloquea, sin respuesta): (1) ¿se acepta `api` en Python y entrenamiento en subproceso Python, siendo toda la coordinación distribuida código propio en Go? (2) ¿se acepta la subida del dataset a `store` en el registro?

## 9. Bloques

| Bloque | Contenido | Límite | Conferencias |
|---|---|---|---|
| 0 | Plan y contexto — **cerrado** | 10 dic | — |
| 1 | Cimientos y frontera — **cerrado 11 dic** | 13 dic | m00, m02, m05 |
| 2 | `meta`: Raft propio y máquina de estados — **cerrado 15 dic** | 16 dic | m09, m06, m08 |
| 3 | Workers y scheduling — **cerrado 19 dic** | 19 dic | m07, m03, m04 |
| 4 | `store`: RF=3, escritura atómica, checksums, commit del artefacto, reparación, reconciliación de huérfanos, datasets replicados — **cerrado 20 dic** | 22 dic | m08, m11, m07 |
| 5 | Integración Python real: `Remote*Repository` y `RemoteArtifactStore`, cliente con lista de endpoints, serving, estadísticas agregadas, tokens, cliente Python de réplicas | 25 dic | m15, m04 |
| 6 | Dos fallos, partición y heal, duplicados, respuesta perdida, sobrecarga (incluido F16 sobre el reparador); tests públicos | 28 dic | m07, m12 |
| 7 | Harness de campaña (F0–F18 aplicables), registro experimental, instrumentación Ray/nativo, informe, declaración de IA, ficha de defensa | 31 dic | — |

## 10. Qué subir a cada chat nuevo

1. El prompt de apertura (`docs/PROMPT_BLOQUE_N.md`, lo genera el bloque anterior).
2. Este documento actualizado, `Orientacion.md` y `Metodologia.md`.
3. `docs/PROTOCOLO.md`, `docs/DECISIONES.md` y `docs/WORKERS.md` (y `docs/STORE.md` desde el Bloque 5).
4. Las conferencias indicadas en la tabla.
5. El paquete de código que genera `bash scripts/bundle_bloque_N.sh`.
6. `FASE1.md` solo si el bloque lo pide. `EXPERIMENTOS_FASE_1.md` en 3 y 7; `EXPERIMENTOS_BLOQUE_4.md` en 6 y 7.

**Nota práctica:** los HTML de conferencias subidos en el Bloque 4 eran solo las páginas-resumen de los capítulos; el capítulo 9 (Replicación y consistencia) no estaba. Conviene subirlo si se quiere fundamentar la consistencia de lecturas del Bloque 5.

## 11. Hallazgos de Fase 1 que son requisitos de diseño

H1 tarea atada al driver → job sobrevive a cualquier proceso salvo el worker. H2 resultado terminado perdido al reiniciar → commit durable por Raft. H3 fallo de tarea ≠ fallo de membresía → distinguir señales. H4 estado perezoso → eventos y tiempos reales. H5 texto de error filtrado → códigos propios. H6/H7 reparto y penalización por saturación → política explícita y línea base. H8 muertos acumulados → membresía que retira. H9 sin artefacto parcial → «persistir antes, commit después». H10 re-registro automático del worker. **Estado: H1–H10 resueltos en B1–B4; H2 completo con el reconciliador y el reparador (B4).**

## 12. Estado

- Bloques 0, 1, 2 y 3: cerrados.
- **Bloque 4: cerrado (20 dic).** Ver `docs/RESUMEN_BLOQUE_4.md`, `docs/FICHA_BLOQUE_4.md`, `docs/STORE.md`, `docs/EXPERIMENTOS_BLOQUE_4.md` y `docs/DECISIONES.md`.
- Bloque 5: pendiente de abrir (integración Python real; límite 25 dic). Prompt en `docs/PROMPT_BLOQUE_5.md`.
