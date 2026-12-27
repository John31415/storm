# STORM — Contexto de trabajo para la Fase 2 (rediseño nativo)

> Documento vivo. Se pega (o adjunta) en cada chat de bloque. Al cerrar un bloque se actualizan las secciones 2, 3, 8, 9 y 12.
> Creado en el Bloque 0 (10 dic 2026). Base: repo en commit `ad0935a`, Fase 1 congelada (rama `ray-prototype`).
> **Actualizado en el cierre del Bloque 7 (27 dic 2026).** Trabajo en la rama `native-go-runtime`; `main` avanza con ella (`--ff-only`). La Fase 1 está en `ray-prototype` (commit `ad0935a`).

## 1. Reglas del juego (no negociables)

| Regla | Consecuencia |
|---|---|
| Ray queda prohibido como dependencia runtime | La parte distribuida se reescribe en Go. El resto del código se conserva |
| Prohibida toda librería que oculte una operación distribuida | Sin librerías de Raft, etcd, bases replicadas, service discovery, **balanceadores**. Solo stdlib de Go + serialización. En Python, el cliente HTTP es la stdlib (`httpx` es dependencia de desarrollo y **no está en la imagen**) |
| Nivel 2: el sistema sigue funcionando con **dos fallos simultáneos** | Dos procesos, dos nodos, o un proceso y un nodo distintos. Un nodo caído arrastra todos sus procesos |
| Contrato observable v1 congelado | Mismas rutas, ciclo `PENDING→RUNNING→SUCCEEDED\|FAILED`, un modelo activo por nombre, rollback con `deploy`, errores `{"error","detail"}`. Solo mejoras de FASE1 §4.7 y las extensiones **aditivas** de `PROTOCOLO.md` §13 |
| Defensa individual | Cada bloque cierra con una ficha de defensa (invariantes, dónde vive cada garantía, predicción ante cada fallo) |
| Entrega del informe de arquitectura | **1 ene 2027, 23:59 UTC−04:00** |
| **Prohibido `docker compose`** (el profesor) | Todo se orquesta con `docker run`/`docker network` desde `scripts/cluster_env.sh`; los nodos se resuelven por `--network-alias nX` |
| Terminología | Nuestras unidades son **BLOQUES**. "Fase 1/2/3" son solo las del curso |
| **El código Python va dentro de la imagen** | Tras tocar Go **o** Python: `bash scripts/build_image.sh` y `bash scripts/cluster_fresh.sh`. El arnés avisa si la imagen está desactualizada |

Dudas sobre una dependencia: se consulta al profesor; sin respuesta, es no.

## 2. Estado real del repo (al cierre del Bloque 6)

- **Python 3.11** (FastAPI, SQLAlchemy/SQLite solo para tests y logs de inferencia, scikit-learn, pandas). **Ray ya no es dependencia.** **497 tests.** Pruebas públicas: `bash scripts/test_public.sh`. `src/storm/infrastructure/execution` (`training_tasks`, `task_registry`) **retirado**.
- Arquitectura por capas: `domain/` → `application/{interfaces,services}` → `infrastructure/` + `serving/` + `ml/` + `worker/` → `api/`. Raíz de composición: `create_app(settings, cluster)`; `api/main.py` expone `create_node_app`, que usa
  **`build_cluster(settings)`** (`infrastructure/cluster/remote_cluster.py`). `FakeCluster` solo para tests (`STORM_ALLOW_FAKE_BACKEND=1`).
- **Clientes Python (stdlib) en `infrastructure/cluster/`:** `meta_client.py` (lista de endpoints, líder, `no_quorum` ⇒ reintento con el mismo id hasta 5 s, `outcome_unknown`), `replica_client.py` (mismo algoritmo que `internal/blobclient`; contraste con
  `testdata/order_vectors.json`), `remote.py` (repositorios y directorio de workers), `remote_artifacts.py` (`RemoteArtifactStore`, subida de datasets), `peer_stats.py` (canal `api↔api`).
- **Serving:** `DeploymentService` lee el puntero «modelo activo» con ReadIndex + TTL 1000 ms + stale-if-error 30 s + **modo degradado** (las peticiones no esperan a `meta`; sondeo de fondo); `serving/warmup.py` precarga scikit-learn al arrancar.
  `POST /jobs` acepta `Idempotency-Key`; `GET /inference/stats` agrega los logs de todos los nodos (`X-Storm-Stats-Missing`).
- **Go (stdlib):** `go.mod`, `cmd/{meta,store,worker,nodeinit,blobctl}`, `internal/{clock,config,httpx,ids,logx,nodeinit,service,simnet,raft,meta,worker,store,blobclient}`.
  - **`meta`:** Raft propio de 5 réplicas (B2) + membresía y scheduling (B3) + réplicas de blobs, reparador y reconciliador en el líder (B4).
  - **`store`:** blobs inmutables con cabecera-checksum, `link(2)`, lectura verificada, cuarentena de corruptos; matriz de roles (`docs/STORE.md`, `PROTOCOLO.md` §12).
  - **`worker`:** agente real con `StoreSink` y `StoreDatasets` sobre `internal/blobclient`. **`blobctl`:** `put|get|ls|seed-dataset` (ya no se usa para registrar datasets: lo hace el `api`).
- **Infraestructura:** imagen `storm:native` (binarios Go **y** código Python dentro); clúster de 5 nodos con `docker run` (2 CPU y 2,5 GB por nodo, sin reinicio automático); contenedores `storm-nX-1`, `meta` publicado en `900X`, **API en `800X`**;
  `store` y `worker` **no** se publican (acceso con `docker exec`); volúmenes `storm_nX-data`; `datasets/` montado de solo lectura en `/seed/datasets` (**`STORM_API_DATASETS_SOURCE`**, no `STORM_DATASETS_ROOT`, que es la caché del worker `/data/dscache`).
  `cluster_env.sh` **fija** `STORM_WORKER_*`, `STORM_META_*`, `STORM_STORE_*` y `STORM_API_*` en los 5 nodos (`STORM_API_PRELOAD_ML`, `STORM_API_ACTIVE_TTL_MS`, `STORM_API_ACTIVE_STALE_MAX_MS`, plazos de `meta`).
  Scripts: `{build_image,cluster_up,cluster_down,cluster_fresh}.sh`, `scripts/faults/` (F1–F7, F16), `scripts/{smoke_worker.py,smoke_api.py,run_campaign_b3.sh,run_campaign_b4.sh,run_campaign_b5.sh,bundle_bloque_N.sh}`,
  `scripts/experiments/{meta,worker,store,api}_experiments.py` (+ `api_lib.py`).
- **Runner de entrenamiento:** `python -m storm.worker.run` (PROTOCOLO §7); sus tests cubren ya los **cuatro** algoritmos.

## 3. El corte: qué se queda y qué se sustituye

| Pieza actual | Destino |
|---|---|
| `ml/*` | Se queda en Python (subproceso del worker) |
| `domain/*`, `domain/job_params.py` | Se quedan. `Model` gana `artifact` y `algorithm`; `Dataset`, `blob_key`/`checksum`/`replicas` (valores por defecto) |
| `api/*`, `DatasetService`, `ModelService`, `InferenceService`, `InferenceStatsService` | Se quedan; `DatasetService` sube a `store` antes de registrar; `InferenceStatsService` agrega entre nodos |
| `JobService` | Solo lectura de transiciones (las gobierna `meta`) + `Idempotency-Key` |
| `Executor` / `RayExecutor` | Retirados. `list_workers` la sirve la membresía de `meta` |
| `Sqlite*Repository` (jobs, modelos, datasets) | **Sustituidos por `Remote*Repository`** (solo quedan para tests) |
| `FilesystemArtifactStore` | **Sustituido por `RemoteArtifactStore`** (solo queda para tests) |
| `SqliteInferenceLogRepository` | Se mantiene **local por nodo**; estadísticas agregadas consultando a los pares |
| `training_tasks`, `task_registry` | **Retirados (B5)** |
| `scripts/huerfanos.py` | Su función es el reconciliador de `meta`; **retirado** |

**Estado del corte tras el Bloque 5:** hecho el agente, la membresía, el scheduling, `store`, el reparador, el reconciliador, **los repositorios remotos, el almacén remoto de artefactos y la API sobre el clúster real**.
**Pendiente:** nada del corte.

## 4. Arquitectura objetivo

5 contenedores (nodos). Cada uno aloja 4 procesos independientes:

| Proceso | Lenguaje | Rol |
|---|---|---|
| `meta` | Go | Réplica de un grupo Raft propio (5 miembros, quórum 3). Máquina de estados: datasets, jobs, modelos, activo por nombre, membresía de workers, leases, registro de réplicas de blobs. WAL en disco local. En el líder: scheduler, reparador y reconciliador |
| `store` | Go | Blobs de datasets y artefactos con checksum. RF=3. Un artefacto es durable cuando hay 3 copias confirmadas **y** registradas por Raft |
| `worker` | Go + subproceso Python | Se registra y envía latidos. Ejecuta jobs con lease y token de `attempt`. Sube el artefacto a 3 `store`, luego reporta `commit` |
| `api` | Python (FastAPI) | **Sin estado propio** (salvo logs de inferencia locales y cachés descartables). Cualquier nodo atiende. Resuelve el líder de `meta`, sube datasets a 3 `store`, sirve inferencia. **El failover entre `api` lo hace el cliente** |

| Responsabilidad de Ray | Quién la asume ahora |
|---|---|
| Scheduling | **Hecho (B3).** El líder de `meta` asigna al worker vivo con menos carga (empate por `node_id`) |
| `ObjectRef` en memoria (H1, H2) | **Hecho (B2-B4):** `commit` es un comando Raft que crea el modelo y registra el artefacto con ≥3 réplicas |
| Estado perezoso (H4) | **Hecho (B3):** eventos del worker con tiempos reales |
| Reintentos | **Hecho (B3):** lease expirado ⇒ `attempt+1`; artefacto en `models/{job}/{attempt}/…`; fencing |
| Membresía y fallos (H3, H8) | **Hecho (B3):** latidos + lease (7 s) + autoexpiración del agente (5 s) |
| Huérfanos (H2) | **Hecho (B4):** reconciliador en el líder de `meta` (limpiar, nunca promover) |
| Reparación de réplicas | **Hecho (B4):** reparador en el líder; gracia 5 s desde el primer fallo; CAS |
| Serving | **Hecho (B5):** el puntero «modelo activo» vive en Raft; cualquier `api` carga el artefacto verificado desde cualquier réplica; lectura con TTL, stale-if-error y modo degradado |
| Reintento seguro en el borde público | **Hecho (B5):** `Idempotency-Key` ⇒ `job_id` determinista |

**Omisiones justificables en el informe:** sin gossip/DHT, sin gRPC, sin autoscaling, sin scrub ni recolección de excedentes, sin balanceador de `api` (el cliente conmuta).

## 5. Análisis rápido de doble fallo

| Par de fallos | Qué debe ocurrir | Evidencia |
|---|---|---|
| 2 `meta` | Quedan 3 de 5: hay quórum | B2: 30 pruebas; **B5 D1:** 0 fallos, 839 ms máx, ciclo completo OK |
| 2 `worker` | Jobs en vuelo expiran lease y se reasignan; `max_attempts=3` cubre dos muertos y uno vivo | B3: un worker; dos simultáneos en tests unitarios |
| Líder `meta` + worker con el job | `attempt 2` tras elección + lease | B3, P7: mediana 7,85 s, 1 modelo |
| Nodo congelado | El agente se autoexpira y se re-registra | B3, P3 |
| 2 `store` | Queda ≥1 copia; reparación; un job nuevo termina en los 3 `store` vivos | B4 R2: 6,5–8,1 s; **B5 D2:** 0 fallos, dataset en los 3 vivos |
| 2 nodos / nodo + `store` | Quórum 3/5; el nuevo líder reinicia la gracia; reparación | B4 R3/R4; **B5 D3:** `docker kill` n4+n5, 0 fallos, cabecera `n4,n5` |
| 2 `api` / `api` + líder de `meta` | El cliente prueba el siguiente endpoint | **B5 A1, D4:** 0 fallos; el `api` revive en 4,5 s |
| Partición 3\|2 o 4\|1 y heal | La mayoría opera; la minoría 503 y vista vieja ≤ 30 s; converge sola | B6 N1–N3 (n=3): 0 fallos en la mayoría, convergencia ≈ 1 s |
| `deploy` con 2 de 3 réplicas caídas | Se descarga de la superviviente, verificada | **B5 A3:** 200, predicción idéntica, SHA correcto |

Límite honesto: un tercer fallo posterior no está cubierto; con ≥3 `store` caídos no se crean artefactos nuevos (`artifact_upload_failed`, `dataset_upload_failed`); con 3 `meta` caídos solo hay inferencia con vista vieja ≤ 30 s (A7′).

## 6. Frontera Python ↔ Go

Todo por `net/http` + JSON, con token por rol. **Fijado en `docs/PROTOCOLO.md`** (manda sobre este resumen; §11, §12 y §13 son las enmiendas de B3, B4 y B5). Puertos por nodo: `meta :7001`, `store :7002`, `worker :7003`, API `:8000`. Todo proceso Go responde `GET /healthz` sin autenticación.

- **`api` → `meta`:** `POST/GET /v1/datasets` (con `replicas`), `POST /v1/jobs` (idempotente por `id`), `GET /v1/jobs[/{id}]`, `GET /v1/models` (incluye `artifact.replicas`), `POST /v1/models/{id}/activate`, `GET /v1/workers`.
- **`worker` → `meta`:** `register` (con `nonce` y `slots`), `heartbeat`, `claim`, `started`, `commit` (≥3 réplicas distintas), `fail`.
- **`api`/`worker` → `store`:** `PUT/GET/HEAD /v1/blobs/{key...}` con checksum; `DELETE`, `POST /v1/pull/{key...}` y `GET /v1/inventory` solo para el rol `node`. Matriz de roles en `PROTOCOLO.md` §12.1.
- **`api` ↔ `api` (B5):** `GET /internal/inference/samples` con token `node` (§13.2).
- **`worker` (Go) → entrenamiento (Python):** subproceso `python -m storm.worker.run`, payload JSON por stdin, una línea JSON por stdout.

## 7. Cambios previstos en el código Python — **todos hechos** (1–5 en B1; 6 en B4–B5)

6. **Datasets:** al registrar, el `api` sube el fichero a `store` (RF=3) y registra con `replicas`. **Hecho (B5).**

## 8. Decisiones y supuestos

**Fijados** (confirmados por el estudiante): ML y resto del código Python se quedan en Python; no se crea repo nuevo; almacenamiento local con ficheros propios y WAL; 5 nodos.

**Fijados en los Bloques 1 a 4** (ver `docs/DECISIONES.md`, `docs/WORKERS.md`, `docs/STORE.md`): rama `native-go-runtime`; ciclo v1 sin `RUNNING→PENDING`; `job_id` del cliente; Raft propio (latido 100 ms, elección [500, 1000) ms); CP en partición; lecturas ReadIndex; WAL propio;
`docker compose` prohibido; `heartbeat_ms` 1000, `lease_ms` 7000, `worker_self_ms` 5000, `max_attempts` 3, `max_queue` 16, `slots` 1; `incarnation` por Raft; scheduling «menos carga primero»; RF=3 exacto y `min_replicas`=3; reparador y reconciliador en el líder de `meta`;
limpiar, nunca promover; gracia 5 s; `Parallel`=2 + `Busy` 200 ms; huérfanos a los 30 s (datasets 10 min); matriz de roles de `store`; `fail artifact_upload_failed` si no hay 3 confirmaciones en 30 s.

**Fijados en el Bloque 5** (ver `docs/API_REMOTA.md`, `docs/DECISIONES.md` «Actualización del Bloque 5», `docs/PROTOCOLO.md` §13): cliente HTTP de la stdlib; cliente de `meta` con plazo 5 s (intento 1 s) y reintento con el mismo id; **failover entre `api` en el cliente**;
cliente de réplicas idéntico al de Go (contraste con vectores); descarga verificada contra el checksum de `meta`; `Idempotency-Key` ⇒ `job_id` determinista; lectura del puntero activo: **ReadIndex + TTL 1000 ms + stale-if-error 30 s + modo degradado**; precarga de ML;
estadísticas por filas crudas entre nodos con token `node`; puertos no adelgazados; `fake` solo con `STORM_ALLOW_FAKE_BACKEND=1`.

**Fijados en el Bloque 6** (ver `docs/PARTICION.md`, `docs/DECISIONES.md`): CP por operación; vigilante de autoexpiración en el agente; el cliente conmuta ante 503 solo si repetir es seguro; como mucho 16 peticiones esperan a `meta` (`STORM_API_META_MAX_WAITERS`); sin Pre-Vote ni snapshots; F6 mueve solo la minoría.

**Fijados en el Bloque 7:** un runner muerto por una señal ajena se reintenta (el agente abandona el intento y vence su lease); un runner que sale con error sigue siendo terminal; el scheduler libera el hueco del intento perdido antes de reasignar. `internal/proto` ya no existe.

**Pendientes de decisión:** recolección de excedentes y de las cachés (datasets del worker, artefactos del `api`); (el cortacircuitos se sustituyó en B6 por el límite de espera).

**A consultar al profesor** (no bloquea, sin respuesta): (1) ¿se acepta `api` en Python y entrenamiento en subproceso Python, siendo toda la coordinación distribuida código propio en Go? (2) ¿se acepta la subida del dataset a `store` en el registro?

## 9. Bloques

| Bloque | Contenido | Límite | Conferencias |
|---|---|---|---|
| 0 | Plan y contexto — **cerrado** | 10 dic | — |
| 1 | Cimientos y frontera — **cerrado 11 dic** | 13 dic | m00, m02, m05 |
| 2 | `meta`: Raft propio y máquina de estados — **cerrado 15 dic** | 16 dic | m09, m06, m08 |
| 3 | Workers y scheduling — **cerrado 19 dic** | 19 dic | m07, m03, m04 |
| 4 | `store`: RF=3, checksums, reparación, huérfanos, datasets replicados — **cerrado 20 dic** | 22 dic | m08, m11, m07 |
| 5 | Integración Python real — **cerrado 23 dic** | 25 dic | (se recibieron cap. 8 y 12) |
| 6 | Partición y heal, agujero negro, sobrecarga, tests públicos — **cerrado 26 dic**. Sin medir: F3, F4 parcial, F8/F9 de red, arranque en frío, Pd.5/Pd.6 | 28 dic | m07, m12, cap. 9 y 10 |
| 7 | Informe, declaración de IA, README, comparación Ray/nativo, ficha de defensa, reintento del runner — **cerrado 27 dic** | 31 dic | — |

## 10. Qué subir a cada chat nuevo

1. El prompt de apertura (`docs/PROMPT_BLOQUE_N.md`, lo genera el bloque anterior).
2. Este documento actualizado, `Orientacion.md` y `Metodologia.md`.
3. `docs/PROTOCOLO.md`, `docs/DECISIONES.md`, `docs/WORKERS.md`, `docs/STORE.md` y (desde el Bloque 6) `docs/API_REMOTA.md`.
4. Las conferencias indicadas en la tabla.
5. El paquete de código que genera `bash scripts/bundle_bloque_N.sh`.
6. `FASE1.md` solo si el bloque lo pide. `EXPERIMENTOS_FASE_1.md` en 3 y 7; `EXPERIMENTOS_BLOQUE_4.md` y `EXPERIMENTOS_BLOQUE_5.md` en 6 y 7.

**Nota práctica:** el capítulo 9 (Replicación y consistencia) llegó en el Bloque 6.

## 11. Hallazgos que son requisitos de diseño

**De la Fase 1:** H1 tarea atada al driver → job sobrevive a cualquier proceso salvo el worker. H2 resultado terminado perdido al reiniciar → commit durable por Raft. H3 fallo de tarea ≠ fallo de membresía → distinguir señales. H4 estado perezoso → eventos y tiempos reales.
H5 texto de error filtrado → códigos propios. H6/H7 reparto y penalización por saturación → política explícita y línea base. H8 muertos acumulados → membresía que retira. H9 sin artefacto parcial → «persistir antes, commit después». H10 re-registro automático del worker.
**Estado: H1–H10 resueltos en B1–B4.**

**De la Fase 2 (medidos en el Bloque 5):** B5-1 el primer `deploy` de un proceso `api` tarda 6,4–7,7 s por el arranque en frío de scikit-learn ⇒ precarga (78,5 ms). B5-2 con `meta` sin quórum cada petición esperaba el plazo de 5 s ⇒ modo degradado (773 frente a 13 inferencias en 25 s).
B5-3 el reparador puede mover réplicas **durante** un experimento: leer el registro justo antes de inyectar el fallo. B5-4 el pre-chequeo de nombre no evita huérfanos bajo registros concurrentes (4 de 5). B5-5 ReadIndex cuesta 7,4 ms, no un latido.
B5-6 la API v1 tiene una URL: el failover y la idempotencia de reintento son responsabilidad del cliente o de `Idempotency-Key`.

## 12. Estado

- Bloques 0, 1, 2, 3 y 4: cerrados.
- **Bloque 5: cerrado (23 dic).** Ver `docs/RESUMEN_BLOQUE_5.md`, `docs/FICHA_BLOQUE_5.md`, `docs/API_REMOTA.md`, `docs/EXPERIMENTOS_BLOQUE_5.md` y `docs/DECISIONES.md`.
- **Bloque 6: cerrado (26 dic).** Ver `docs/RESUMEN_BLOQUE_6.md`, `docs/FICHA_BLOQUE_6.md`, `docs/EXPERIMENTOS_BLOQUE_6.md`.
- **Bloque 7: cerrado (27 dic).** Ver `docs/INFORME.md`, `docs/RESUMEN_BLOQUE_7.md`, `docs/FICHA_DEFENSA.md`, `docs/COMPARACION.md`, `docs/IA_USO.md`. Campaña del 27 dic en `docs/EXPERIMENTOS_BLOQUE_7.md`; límite nuevo: un nodo lento provoca elecciones repetidas. Pendiente del autor: registrar la entrega.
- Preparación de la defensa: `docs/PROMPT_DEFENSA.md`.
