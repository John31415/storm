# STORM — Informe de arquitectura (Fase 2: rediseño sin Ray)

**Proyecto P01.** Plataforma distribuida de entrenamiento y serving de ML.
STORM: *Scalable Training, Orchestration, Replication and Machine Learning Model Deployment*.
**Fecha:** 27 dic 2026. Ramas `main` y `native-go-runtime`; la versión con Ray está en `ray-prototype`.

## 0. Cómo leer este informe

Cada afirmación lleva, cuando importa, una de estas etiquetas:

| Etiqueta | Significado |
|---|---|
| **[Medido]** | Observado en el clúster Docker de 5 nodos |
| **[Test]** | Cubierto por una prueba determinista (`bash scripts/test_public.sh`) |
| **[Diseño]** | Se sigue del diseño y del código; no hay un experimento que lo aísle |
| **[Suposición]** | No verificado |

Entorno de todas las medidas: **un solo host** (12 CPU lógicas, 15 GiB), 5 contenedores con 2 CPU y 2,5 GB, red Docker. Los contenedores no son dominios de fallo físicos independientes. Las muestras son pequeñas (n = 3 a 12 por celda): no se presenta ningún percentil como garantía.

---

## 1. Servicio y garantías

### 1.1 Problema

Muchos experimentos de entrenamiento concurrentes, workers que aparecen y desaparecen, datasets y modelos que se mueven entre máquinas, un estado de jobs que debe sobrevivir a fallos y modelos que luego hay que servir. El algoritmo de aprendizaje no es la parte difícil.

### 1.2 Clientes y operaciones

El contrato público (v1) se congeló en la Fase 1 y no cambió de rutas ni de semántica.

| Cliente | Operación | Resultado observable |
|---|---|---|
| Quien entrena | `POST /datasets`, `GET /datasets[/{id}]` | Dataset registrado por ruta relativa |
| Quien entrena | `POST /jobs`, `GET /jobs[/{id}]` | Job `PENDING → RUNNING → SUCCEEDED \| FAILED`, con métricas y modelo |
| Quien sirve | `GET /models[/{id}]`, `POST /models/{id}/deploy` | Versiones conservadas y **un solo modelo activo por nombre**. Volver a una versión anterior es otro `deploy` |
| Quien sirve | `POST /inference/{model_id}` | Predicción, solo del modelo activo |
| Operador | `GET /workers`, `GET /inference/stats` | Miembros vivos y muertos, total, errores, latencia media y p95 |

Algoritmos (lista cerrada): `linear_regression`, `tfidf_logreg`, `kmeans`, `mlp`. Errores: `{"error": "<código>", "detail": "<texto>"}`. El código es contrato y el texto no.

**Extensiones aditivas** respecto a la Fase 1: tiempos reales de inicio y fin; campos `worker`, `attempt` (número de intento, `0` si nunca se asignó) y `error_code` en el job; códigos de error normalizados; cabecera opcional `Idempotency-Key` en `POST /jobs`, códigos `cluster_unavailable`, `dataset_upload_failed` e `idempotency_key_conflict`, y cabecera de respuesta `X-Storm-Stats-Missing`.

### 1.3 Modelo de fallos

- **Se tolera:** dos fallos simultáneos cualesquiera, de procesos o de nodos completos, partiendo del sistema sano (5 nodos arriba y cada blob con 3 copias). Un fallo es una parada (*crash-recovery*): el disco sincronizado sobrevive.
- **Se diseñó además** para retraso, pérdida y duplicación de mensajes y para particiones.
- **No se cubre:** fallos bizantinos, pérdida o corrupción del disco de un `meta`, un tercer fallo, pérdida del host.

### 1.4 Garantías de safety

| # | Garantía | Dónde se implementa | Invariante que la sostiene | Evidencia | Cómo se falsaría |
|---|---|---|---|---|---|
| G1 | Lo confirmado por `meta` no se pierde ni se duplica con ≤ 2 réplicas caídas | Raft propio (`internal/raft`), WAL con `fsync` antes de responder | Toda entrada confirmada está en ≥ 3 de 5 réplicas. Dos mayorías se intersecan | [Medido] "exactamente una vez" correcto en las 30 pruebas de dos `meta` caídos. [Test] `TestProgressWithMajority`, `TestRestartRecoversWithFileWAL` | Un id confirmado ausente tras la elección |
| G2 | La minoría de una partición no confirma escrituras | Quórum de Raft y CheckQuorum | Confirmar exige 3 copias persistidas | [Medido] 0 confirmaciones de la minoría en 10/10 (seguidor o líder aislado) y en las series N1 y N2. [Test] `TestIsolatedLeaderCannotCommit` | Un id enviado solo a la minoría presente tras el heal |
| G3 | Un modelo reconocido tiene su artefacto, y no hay modelo sin job `SUCCEEDED` | Comando `commit` de `meta` | Un solo comando marca `SUCCEEDED`, crea el `Model` y registra el artefacto | [Test] `TestCommitMarksJobAndCreatesActiveModelTogether` | Modelo sin job `SUCCEEDED`, o al revés, tras matar al líder durante el `commit` |
| G4 | Un artefacto reconocido tiene ≥ 3 réplicas registradas | `store` (publicación atómica) y validación de `commit` | No existe `Model` sin `min_replicas` = 3 ids distintos y conocidos | [Medido] 3 registradas = 3 físicas en R0. [Diseño] ver límite en §1.6 | `commit` con 2 réplicas aceptado |
| G5 | Un job tiene a lo sumo un modelo | Fencing por `(attempt, incarnation)`, un `model_id` derivado de `job_id` | Solo el intento vigente de la encarnación viva muta el job | [Medido] 1 modelo por job en 20 jobs con fallo. [Test] `TestStaleAttemptCannotCommitAndLeavesNoModel` | Dos modelos para un `job_id`, o `commit` viejo aceptado |
| G6 | Un solo modelo activo por nombre | `activeByName` en la máquina de estados | Un mapa tiene un valor por clave | [Diseño] por construcción | Dos modelos con `is_active` y el mismo nombre |
| G7 | Nunca se cargan bytes distintos de los registrados | Cliente de réplicas del `api` | SHA-256 comparado con el de `meta` antes de publicar en la caché | [Medido] SHA de la caché igual al registrado. [Test] se descartan réplicas corruptas | Cargar un fichero con otro hash |
| G8 | Un `deploy` fallido no cambia el activo | `DeploymentService.deploy` | Se carga el artefacto **antes** de activar | [Medido] 503 en 48 ms con las 3 réplicas caídas, puntero intacto | Puntero cambiado tras un 503 |
| G9 | Reintentar `POST /jobs` con la misma `Idempotency-Key` no crea otro job | `JobService`, `create_job` | `job_id = uuid5(espacio, clave)` y creación idempotente por id | [Medido] 8/8 ensayos con 1 job y 10 POST concurrentes dan 1 job. [Test] `tests/unit/test_api_idempotency_key.py` | Dos jobs con la misma clave |
| G10 | Nunca se sirve un modelo que no haya sido activo, y su obsolescencia está acotada | Puntero en Raft, TTL y modo degradado en el `api` | Edad de la vista ≤ 1 s con `meta` sano, ≤ 30 s sin él | [Medido] ventana máxima 1004,1 ms. Vista vieja servida hasta el plazo y después 503 | Respuesta 200 con una vista de más de 30 s |

### 1.5 Objetivos de disponibilidad y rendimiento (no son garantías)

| Objetivo | Medido |
|---|---|
| Elección de `meta` tras caer el líder | Mediana 0,64–0,66 s (n = 8 y 12) |
| Elección con dos nodos caídos | Mediana 0,81 s, p95 = máx = 1,76 s (n = 5) |
| Job reasignado tras morir su worker | 6,26–6,38 s (n = 5) |
| Líder de `meta` y worker a la vez | 7,81–8,02 s hasta `attempt 2` (n = 3) |
| Volver a 3 réplicas | 6,5–8,5 s |
| Inferencia en normalidad | p50 22,8 ms, p95 29,1 ms |
| `GET /jobs/{id}` (lectura linealizable) | p50 7,4 ms, p95 8,6 ms |

### 1.6 Lo que STORM no promete

1. **Sin `Idempotency-Key`, `POST /jobs` es *at-least-once*** [Medido: 4/4 reintentos duplican].
2. Un `503` de escritura puede haberse aplicado (**resultado desconocido**). `submission_failed` devuelve el `job_id` para consultarlo. La excepción es `queue_full`: el job no existe.
3. Repetir `POST /datasets` tras perder la respuesta da `409`. Repetir un `deploy` puede pisar otro `deploy` posterior.
4. `meta` registra las réplicas que el worker **dice** haber confirmado. Una puede caer entre la confirmación y el `commit`; el reparador lo detecta después.
5. No hay verificación periódica de blobs: la corrupción de un blob que nadie lee no se detecta.
6. **Las estadísticas de inferencia no se replican.** Con un `api` caído faltan sus filas (se declara en `X-Storm-Stats-Missing`) y reaparecen cuando vuelve.
7. **Un fallo propio del entrenamiento no se reintenta** (`training_error`, o `runner_crashed` si el runner sale con error). Solo se reintenta cuando el runner muere por una señal (§3.8).
8. No hay reinicio automático de procesos: la redundancia perdida de `meta` no vuelve hasta que un operador revive el proceso.
9. El cliente debe conocer varios nodos y conmutar entre ellos.

---

## 2. Arquitectura sin Ray

### 2.1 Nodos y procesos

Cinco nodos idénticos. Cada uno ejecuta `nodeinit`, que arranca cuatro procesos independientes.

```mermaid
flowchart TB
    C["Cliente: lista de 5 api"]
    subgraph N["Nodo nX (x = 1..5)"]
        API["api :8000 (Python)<br/>caché de artefactos, log de inferencia"]
        META["meta :7001 (Go)<br/>Raft, estado, WAL"]
        STORE["store :7002 (Go)<br/>blobs inmutables"]
        WORKER["worker :7003 (Go)"]
        RUN["runner: subproceso Python"]
        WORKER -->|"stdin y stdout JSON"| RUN
    end
    C -->|"HTTP público v1"| API
    API -->|"/v1 (token client)"| META
    API -->|"blobs (token client)"| STORE
    API <-->|"muestras (token node)"| API
    WORKER -->|"register, heartbeat, claim, commit (token worker)"| META
    WORKER -->|"blobs (token worker)"| STORE
    META <-->|"Raft (token node)"| META
    META -->|"inventario, pull, borrado (token node)"| STORE
    STORE <-->|"copia de blobs (token node)"| STORE
```

Las flechas pueden cruzar nodos: cualquier `api` o `worker` habla con cualquier `meta` o `store`. Todo es `net/http` y JSON (los blobs van en binario). Los nodos se resuelven por los alias `nX` de la red Docker y la composición es estática, por entorno. `docker compose` no se usa: el clúster se levanta con `docker run` (`scripts/cluster_up.sh`). Los procesos Go usan solo la biblioteca estándar.

### 2.2 Quién asume cada responsabilidad de Ray

| Responsabilidad en la Fase 1 | Quién la asume ahora y cómo |
|---|---|
| Ejecución remota (`@ray.remote`) | El agente `worker` reclama asignaciones y lanza `python -m storm.worker.run` |
| Colas y scheduling | El **líder** de `meta` asigna al worker vivo con menos carga (empate por `node_id`), 1 slot por worker, cola de espera acotada a 16 |
| `ObjectRef` en memoria | No existe. El worker sube el artefacto a 3 `store` y confirma con `commit`, un comando replicado |
| Estado de jobs (SQLite en la API) | Máquina de estados de `meta`, replicada por Raft |
| Membresía (GCS) | `register` con `incarnation`, latidos y lease |
| Detección de fallos | Lease de 7 s en el líder y autoexpiración de 5 s en el agente |
| Reintentos (`max_retries=0`) | `attempt+1` al vencer el lease, hasta 3, con fencing |
| Vida de la tarea atada al driver | El job pertenece a `meta`: ningún `api` es su dueño |
| Filesystem compartido | `store` con RF = 3, checksums y reparación |
| Transporte y descubrimiento (Ray Client) | HTTP con lista estática de endpoints en cada cliente |
| Observabilidad (dashboard) | Logs JSON con `node_id`, `component`, `event`, `request_id`, `job_id`, `attempt`, `term`; `GET /healthz`; `GET /v1/status` (diagnóstico) |

No se reconstruyen scheduling general, gestión de objetos, autoscaling ni ejecución de código arbitrario: este problema no los necesita.

### 2.3 Qué estado existe y quién lo posee

| Estado | Propietario | Réplicas | Consistencia |
|---|---|---|---|
| Datasets, jobs, modelos, activo por nombre | `meta` | 5 (quórum 3) | Linealizable (ReadIndex) |
| Workers e `incarnation`, asignaciones, `attempt` | `meta` | 5 | Linealizable |
| Registro de qué `store` tiene cada blob | `meta` | 5 | Linealizable, cambia por compare-and-set |
| Últimos latidos (`lastSeen`, `jobSeen`) | Memoria del líder | 0 | Se reconstruye con una gracia tras cada elección |
| Contenido de datasets y artefactos | `store` | 3 | Inmutable y verificado por hash |
| Puntero activo cacheado | Cada `api` | — | Obsolescencia acotada |
| Caché de artefactos y datasets | `api` y `worker` | — | Por contenido: no puede quedar obsoleta |
| Log de inferencia | Cada `api` (SQLite local) | 0 | Agregado al consultar |

### 2.4 Decisiones principales

**CP en partición.** La mayoría opera; la minoría responde `503` y solo sirve inferencia con una vista de ≤ 30 s. Elegir disponibilidad en la minoría obligaría a reconciliar jobs y modelos divergentes.

**Consenso solo para lo que cambia.** El contenido de los blobs es inmutable y no necesita acuerdo para leerse. Solo el registro de réplicas y el estado pasan por Raft.

**Cuándo es durable un artefacto:** cuando ≥ 3 `store` confirmaron tras `fsync` **y** un `commit` aplicado registró esas réplicas. RF = 3 es el número que cabe justo en los 3 nodos que quedan tras dos caídas; con menos copias, las dos caídas podrían llevárselas todas.

**Descubrimiento.** Lista estática de 5 nodos. Gossip o DHT añadirían mecanismo sin resolver nada de este problema. Coste: no hay cambios de membresía.

---

## 3. Fichas de componentes

### 3.1 Cliente (fuera del sistema, parte del protocolo de disponibilidad)

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Elegir un `api` y conmutar ante fallo |
| **Estado** | Lista de endpoints |
| **Decisión** | Ante error de conexión prueba el siguiente nodo. Ante `503` solo salta si repetir es seguro, una ronda como máximo. `POST /jobs` exige `Idempotency-Key` para repetirse |
| **Por qué** | La API v1 tiene una URL. Un balanceador ocultaría una operación distribuida y está prohibido |
| **Implementado en** | El cliente del arnés de experimentos |
| **Fallo** | **Es el punto único de la API v1.** Un cliente fijado a un `api` caído o en la minoría pierde el servicio [Medido: 100 % de fallos sin conmutación, 0 de 69 con ella en N3] |

### 3.2 `api` (Python, FastAPI)

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Contrato v1: validar, traducir a `meta` y `store`, servir inferencia |
| **Ubicación** | Uno por nodo, `:8000` |
| **Entradas y salidas** | HTTP público. Hacia `meta` `/v1/*`, hacia `store` `/v1/blobs/*`, hacia otros `api` `GET /internal/inference/samples` |
| **Estado** | Ninguno autoritativo. Caché de artefactos por contenido, vista del puntero activo, log de inferencia local |
| **Dependencias** | Quórum de `meta` para escribir y leer; ≥ 3 `store` para registrar datasets |
| **Cómo decide** | Cliente de `meta`: nodo propio primero, recuerda el último con autoridad; `not_leader` o error de red pasan al siguiente; `no_quorum` es resultado desconocido y se reintenta **con el mismo id**; un `4xx` es definitivo. Intento de 1 s y plazo total de 5 s |
| **Serving** | Vista con edad ≤ 1 s: se usa. Si no, lectura ReadIndex. Si `meta` falla: vista vieja ≤ 30 s y **modo degradado** (las peticiones no esperan; un sondeo de fondo por modelo lo restablece). Sin vista válida, `503` |
| **Réplicas** | Mismo orden de candidatos que Go (`sha256(key‖0x00‖node_id)`, nodo propio primero), contrastado con vectores compartidos |
| **Por qué así** | Sin estado autoritativo, cualquier `api` vivo equivale a otro. 5 s supera el peor hueco sin líder medido (≈ 4,2 s). El TTL cambia frescura por disponibilidad |
| **Protección** | Como mucho 16 peticiones esperan a `meta`; el resto recibe `503` inmediato [Medido sin quórum: p95 de inferencia de 36 s a 45–61 ms] |
| **Fallo propio** | El cliente conmuta. Se pierde temporalmente su parte de las estadísticas. Al revivir precarga scikit-learn (el primer `deploy` sin precarga costaba 6,4–7,7 s) |
| **Fallo de dependencia** | Sin quórum: escrituras y lecturas sin caché dan `503` a los 5 s. Réplica ausente o corrupta: prueba la siguiente. Ninguna: `503 model_artifact_unavailable` |

**Registro de un dataset:** validar la ruta bajo `STORM_API_DATASETS_SOURCE`, comprobar el nombre (optimización, decide `meta`), generar `dataset_id`, subir a 3 `store`, registrar en `meta` con checksum y réplicas. Un fallo a mitad deja blobs huérfanos que se limpian a los 10 min.

### 3.3 `meta`: consenso y máquina de estados (Go)

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Única fuente de verdad del estado; decidir el orden de los cambios |
| **Ubicación** | 5 réplicas, `:7001` |
| **Entradas y salidas** | Rutas `/v1/*` (roles `client` y `worker`), `POST /raft/v1/message` (rol `node`) |
| **Estado** | Log, `currentTerm` y `votedFor` en un WAL propio (registros con longitud y dos CRC). La máquina de estados se reconstruye reaplicando el log |
| **Dependencias** | Disco local y 2 réplicas más |
| **Protocolo** | Raft: elección, replicación, commit solo de entradas del mandato actual, no-op al empezar, ReadIndex y CheckQuorum |
| **Cómo decide** | Un seguidor sin contacto en [500, 1000) ms se postula; gana con 3 votos y un log al menos tan actualizado. Una escritura se confirma con 3 copias persistidas. Una lectura exige que una mayoría reconozca al líder **después** de recibirla |
| **Temporizadores** | Latido 100 ms; elección 500–1000 ms (tolera perder 4 latidos, también cuando el entrenamiento agota la CPU del nodo [Suposición sobre la cuota de CPU]); RPC 300 ms |
| **Por qué así** | Un primario con respaldo no resuelve quién es primario tras una partición. Con 5 réplicas y quórum 3 se toleran 2 caídas |
| **Determinismo** | `Apply` no usa reloj ni azar: las marcas de tiempo viajan dentro del comando y `model_id` deriva de `job_id` |
| **Fallo propio** | Con ≤ 2 réplicas caídas se sigue. Una réplica que vuelve repite su WAL y el líder la pone al día. Una cola rota del WAL se descarta; un daño en medio impide arrancar (mejor caído que mintiendo) |
| **Fallo de dependencia** | Sin mayoría, el líder abdica y se responde `503`. Si falla un `fsync`, el nodo se detiene |
| **Recortes** | Sin snapshots (el log crece sin compactar), sin Pre-Vote, sin cambios de membresía |

### 3.4 `meta` en el líder: membresía y scheduler

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Saber qué workers viven, asignar jobs y reasignarlos |
| **Entradas** | `register`, `heartbeat`, `claim`, `started`, `commit`, `fail` |
| **Estado** | Replicado: workers, contador de `incarnation`, asignaciones. En memoria del líder: últimos latidos |
| **Protocolo** | Comandos `assign`, `expire_worker`, `retire_worker`, `abandon`, todos compare-and-set |
| **Cómo decide** | Cada 200 ms: tras un cambio de mandato concede una gracia completa; expira workers sin latido en 7 s y jobs que su worker no lista; asigna al worker vivo con menos carga, excluyendo el anterior si hay otro libre; el intento perdido libera su hueco, así que si no hay otro vuelve al mismo worker; al agotar 3 intentos, `FAILED` |
| **Por qué los latidos no van al log** | 5 latidos por segundo, cada uno con `fsync`, en un log sin compactar. Un líder nuevo lo compensa con la gracia |
| **Backpressure** | Con 16 jobs esperando, `503 queue_full` sin crear el job [Medido: 30 en ráfaga, 16 aceptados, los 16 terminan] |
| **Fallo propio** | El nuevo líder reconstruye la cola desde el estado replicado [Medido: 0 expiraciones falsas tras matar al líder con jobs en curso] |
| **Coste** | Una sospecha falsa repite trabajo; no corrompe |

### 3.5 `meta` en el líder: reparador y reconciliador

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Mantener RF = 3 y limpiar blobs huérfanos |
| **Entradas y salidas** | `GET /v1/inventory` de los 5 `store`, `POST /v1/pull`, `DELETE`, comando `set_replicas` |
| **Estado** | Observaciones de inalcanzabilidad, en memoria |
| **Cómo decide** | Cada 2 s (200 ms si queda trabajo). Un `store` que no responde se da por perdido tras 5 s. Uno que responde sin el blob, de inmediato. Ordena por riesgo, 2 copias en paralelo. `set_replicas` es compare-and-set, así que un líder viejo no pisa nada |
| **Limpieza** | **Limpiar, nunca promover.** Borra blobs de jobs terminales, desconocidos o de intentos superados (≥ 30 s) y datasets sin registrar (10 min). Nunca una réplica registrada |
| **Por qué en el líder** | Un solo decisor con acceso al registro |
| **Fallo propio** | El líder nuevo lo reanuda y reinicia la gracia |
| **Límites** | Un `pull` colgado puede frenar el ciclo hasta 65 s por origen [sin medir]. Las copias excedentes no se recolectan. El tope es por número, no por bytes |

### 3.6 `store` (Go)

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Guardar blobs inmutables y servirlos íntegros |
| **Ubicación** | Uno por nodo, `:7002` |
| **Entradas y salidas** | `PUT/GET/HEAD/DELETE /v1/blobs/{key}`, `POST /v1/pull/{key}`, `GET /v1/inventory` |
| **Estado** | Ficheros: cabecera de 83 bytes con el SHA-256 y el cuerpo |
| **Dependencias** | Disco local |
| **Cómo decide** | Escribe a un temporal, `fsync`, publica con `link(2)` (nunca sobrescribe), `fsync` del directorio y solo entonces `201`. Mismo contenido repetido: `200`. Contenido distinto: `409`. Al leer recalcula el hash; si no cuadra, aparta el fichero y responde `500` |
| **Seguridad** | Matriz de roles por prefijo de clave: `worker` escribe `models/*`, `client` escribe `datasets/*` |
| **Por qué así** | No decide nada global: no necesita consenso. La cabecera publica checksum y cuerpo a la vez |
| **Fallo propio** | Las lecturas usan otra réplica; las escrituras van a 3 de los que quedan. Con ≥ 3 caídos no se crean artefactos ni datasets |

### 3.7 `worker` (agente en Go)

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Ejecutar asignaciones y publicar su resultado |
| **Ubicación** | Uno por nodo, `:7003`, 1 slot |
| **Entradas y salidas** | Hacia `meta`: register, heartbeat, claim, started, commit, fail. Hacia `store`: descarga de datasets y subida de artefactos |
| **Estado** | Jobs en curso `(job_id, attempt)`, `incarnation`, caché de datasets |
| **Cómo decide** | Latido cada 1 s y petición de trabajo cada 500 ms si tiene hueco. Si pasan 5 s desde el último latido confirmado, **mata sus runners** y se re-registra. Obedece `revoke` |
| **Por qué 5 s y 7 s** | El agente cuenta desde que envía y el líder desde que recibe: con 5 s < 7 s el runner aislado muere antes de que se pueda reasignar. 5 s cubre una elección (peor caso estimado 4,2 s) |
| **Vigilante** | Un temporizador aparte rearmado en cada ack: un latido colgado no retrasa la autoexpiración (defecto hallado y corregido en el Bloque 6, `TestSelfLeaseExpiresWhileHeartbeatHangs`) |
| **Resultados** | `commit` con resultado desconocido: repite **el mismo** (idempotente). `409`: descarta |
| **Runner muerto por una señal ajena** | No envía `fail`: deja de anunciar el intento, así que vence su lease y `meta` reasigna con `attempt+1`. Ignora ese intento si `claim` se lo reentrega (`dropAttempt`) |
| **Fallo propio** | El líder expira el worker y reasigna. El runner muere con el agente (`Pdeathsig`). Al volver se registra con `incarnation+1` |
| **Fallo de dependencia** | Sin 3 confirmaciones en 30 s: `fail artifact_upload_failed`. Dataset ilegible en todas las réplicas: `dataset_unavailable`. Ambos terminales |

### 3.8 Runner de entrenamiento (subproceso Python)

| Campo | Contenido |
|---|---|
| **Responsabilidad** | Entrenar. No conoce `meta` ni `store` |
| **Protocolo** | Un JSON por stdin, **una línea** JSON por stdout, logs por stderr |
| **Por qué un proceso aparte** | El ML se conserva en Python, y el agente puede matarlo cuando pierde el lease |
| **Fallo** | Excepción: `training_error`. Salida con error o inválida: `runner_crashed`. Ambos terminales. Muerte por una señal (kill externo, falta de memoria): se reintenta, con los mismos 3 intentos |
| **Límite** | `Pdeathsig` solo alcanza al hijo directo. Solo Linux |

### 3.9 `nodeinit`

Supervisor del contenedor (hijo del init de Docker, `--init`). Arranca los cuatro procesos, cada uno en su grupo. **No los reinicia**, para que un `kill` sea un fallo real; se reviven a mano. Si muere, muere el nodo entero.

---

## 4. Una operación de extremo a extremo

Registrar un dataset, entrenar y pedir una inferencia.

```mermaid
sequenceDiagram
    participant C as Cliente
    participant A as api
    participant M as meta (líder)
    participant S as store x3
    participant W as worker
    participant R as runner

    C->>A: POST /datasets
    A->>S: PUT datasets/{id}/data con checksum
    S-->>A: 201 de 3 store
    A->>M: POST /v1/datasets con replicas
    M-->>A: 201 tras replicar en mayoría
    A-->>C: 201 dataset
    C->>A: POST /jobs con Idempotency-Key
    A->>M: POST /v1/jobs con id derivado de la clave
    M-->>A: 201 PENDING
    A-->>C: 201 PENDING
    M->>M: tick del scheduler, comando assign (attempt 1)
    W->>M: claim
    M-->>W: asignación
    W->>M: started
    W->>S: GET del dataset (verificado)
    W->>R: JSON por stdin
    R-->>W: métricas y fichero del modelo
    W->>S: PUT models/{job}/1/model.joblib
    S-->>W: 3 confirmaciones
    W->>M: commit con checksum y replicas
    M-->>W: 200 SUCCEEDED
    C->>A: GET /jobs/{id}
    A->>M: lectura ReadIndex
    A-->>C: SUCCEEDED con model_id
    C->>A: POST /inference/{model_id}
    A->>M: GET /v1/models/{id} si la vista caducó
    A->>S: GET del artefacto si no está en caché
    A-->>C: prediction
```

| Paso | Mensaje | Decisión | Cambio de estado |
|---|---|---|---|
| 1 | `POST /datasets` | El `api` valida la ruta y el nombre | — |
| 2 | 3 × `PUT` del blob | El cliente de réplicas elige los `store`; si uno falla, prueba otro | 3 ficheros durables |
| 3 | `POST /v1/datasets` | `meta` exige ≥ 3 réplicas distintas y nombre libre | Entrada de log: dataset |
| 4 | `POST /jobs` | El `api` valida algoritmo y parámetros; `meta` no los conoce | — |
| 5 | `POST /v1/jobs` (`target` viaja dentro de `params`) | `meta` comprueba dataset, id y tope de cola | Job `PENDING`, `attempt 0` |
| 6 | `assign` (interno) | Menos carga, empate por `node_id`; compare-and-set sobre `from_attempt` | `attempt 1`, `worker`; sigue `PENDING` |
| 7 | `claim` | Entrega lo ya asignado; el agente deduplica por `(job, attempt)` | — |
| 8 | `started` | Fencing de `attempt` e `incarnation` | `RUNNING`, `started_at` real |
| 9 | `GET` del dataset | Verifica el hash; caché por contenido | — |
| 10 | stdin y stdout del runner | El agente sigue enviando latidos | — |
| 11 | `PUT` del artefacto | La clave incluye el `attempt`: dos intentos no se pisan | 3 ficheros durables |
| 12 | `commit` | Fencing, ≥ 3 réplicas | **Un comando:** `SUCCEEDED`, modelo versión `max+1` de `dataset-algoritmo`, activo, artefacto registrado |
| 13 | `GET /jobs/{id}` | ReadIndex | — |
| 14 | `POST /inference/{id}` | Política de vista (§3.2); 409 `model_not_deployed` si no es el activo | Fila en el log local |

Cada entrenamiento exitoso activa su modelo. `POST /models/{id}/deploy` sirve para volver a otra versión: descarga, verifica, carga y **después** activa.

---

## 5. Dos fallos simultáneos y recuperación

### 5.1 Argumento de conteo

Dos fallos cualesquiera afectan como mucho a **2 instancias de cada tipo** de proceso, incluso si son dos nodos completos.

| Recurso | Quedan como mínimo | Se necesitan | Consecuencia |
|---|---|---|---|
| `meta` | 3 de 5 | 3 (quórum) | Se elige líder y se confirma |
| `store` | 3 de 5 | 3 para escribir (RF), 1 para leer un blob sano | Todo blob conserva ≥ 1 copia y se puede escribir |
| `worker` | 3 de 5 | 1 | Los jobs terminan, con menos concurrencia |
| `api` | 3 de 5 | 1 | El cliente conmuta |

Por tipo de operación en vuelo:

| Operación | Por qué sobrevive |
|---|---|
| Escritura en `meta` | Idempotente por clave natural: se reintenta con el mismo id contra el líder nuevo |
| Lectura | Se repite sin efectos |
| Job `PENDING` o `RUNNING` | Está en `meta`. Si muere su worker o matan su runner, `attempt+1`. Con 3 intentos, dos fallos dejan un tercero |
| Subida de blob | Hasta 5 candidatos y 30 s de plazo |
| Inferencia | Cualquier `api` descarga de cualquier réplica; durante la elección usa la vista cacheada |

**El argumento supone** que antes de los fallos cada blob tenía 3 copias y las 5 réplicas de `meta` estaban al día o alcanzables.

### 5.2 Todos los pares, con su evidencia

M = `meta`, S = `store`, W = `worker`, A = `api`. Las campañas se identifican por Bloque (B2 a B6).

| Par | Qué ocurre | Evidencia |
|---|---|---|
| M + M | Quórum 3/5; si cae el líder, elección | [Medido] B2 (5 pruebas de procesos, 5 con el líder en un nodo y `meta` en otro, sin pérdidas ni duplicados); B5 D1: 0 fallos, 839 ms máx. |
| S + S | Queda ≥ 1 copia; reparación a 3 | [Medido] B4 R2; B5 D2: 0 fallos, reparado en 11,2 s. [Test] `TestRepairerRestoresRFAfterTwoStoresFail` |
| W + W | Leases vencen y se reasigna a otros workers | [Medido] 27 dic (`experiments/fase3/`, n = 1): dos jobs, `attempt 2` a los 7,2 s, un modelo cada uno (dos ejecuciones) |
| A + A | El cliente prueba el tercero | [Medido] 27 dic (`experiments/fase3/`, n = 1): 0 lecturas fallidas, los jobs no cambian |
| M + W | Elección, gracia, lease, `attempt 2` | [Medido] B3 P7: 7,81–8,02 s, 1 modelo |
| M + S | Elección y reparación por el líder nuevo | [Medido] 27 dic (`experiments/fase3/`, n = 1): líder y un `store` de otro nodo, 0 lecturas fallidas, job en `attempt 1` |
| M + A | El cliente conmuta y espera la elección | [Medido] B5 D4: 0 fallos, 650,8 ms máx. |
| S + W | `attempt 2`; se escribe en 3 de los 4 `store` | [Medido] 27 dic (`experiments/fase3/`, n = 1): 7,0 s |
| S + A | El job no cambia; el cliente conmuta | [Medido] 27 dic (`experiments/fase3/`, n = 1) |
| W + A | `attempt 2`; el cliente conmuta | [Medido] 27 dic (`experiments/fase3/`, n = 1): 7,5 s |
| Nodo + nodo | Unión de todo lo anterior | [Medido] B2 (nodos), B4, B5 D3 (`docker kill` n4 y n5): 0 fallos, ciclo completo |
| Nodo + proceso | Ídem | [Medido] B2 (mixto), B4 R4 |
| Runner muerto (solo) | Vence el lease del intento y va a otro worker | [Medido] 27 dic: `attempt 2` a los 6,3 s, un modelo (`experiments/fase2/workers/`). Una ejecución anterior acabó en `training_error` por usar un fichero sin la columna objetivo |
| Dos runners, o los cinco | Cada intento perdido libera su hueco y se reasigna | [Medido] 27 dic (`experiments/fase3/`, n = 1): dos en 7,0 s; cinco en 6,8–7,7 s, todos `SUCCEEDED` |

"0 fallos" se refiere a operaciones del cliente del arnés, que conmuta entre `api`. En la campaña del 27 de diciembre son las lecturas de jobs; además, en cada escenario quedaron 3 réplicas en `store` vivos, la inferencia respondió `200` y se pudo registrar un dataset nuevo.

### 5.3 Par representativo: el nodo del líder de `meta` y el nodo que entrena

Es el caso más exigente: caen a la vez 8 procesos, entre ellos quien decide y quien trabaja. Sea **L** el nodo del líder, **W** el que ejecuta el job `J` (`RUNNING`, `attempt 1`) y `n'` un nodo vivo.

**Evidencia de esta traza:** [Medido] el 27 de diciembre (n = 1). Cayeron los nodos `n1` (líder, con un job) y `n2` (con otro job). Los dos jobs pasaron a `n3` y `n4` en `attempt 2` a los 8,9 s y acabaron `SUCCEEDED` con un modelo cada uno; ninguna lectura falló, dataset y modelos quedaron en `n3`, `n4` y `n5`, la inferencia respondió `200` y se registró un dataset nuevo. Los instantes intermedios de la tabla vienen de B2, B3 y B4.

```mermaid
sequenceDiagram
    participant C as Cliente
    participant A as api vivo
    participant M as meta supervivientes
    participant W2 as worker en nodo n'
    participant S as store vivos

    Note over C,S: t = 0, caen los nodos L y W con J en RUNNING
    C->>A: GET /jobs/J (conmuta si usaba L o W)
    Note over M: sin líder, un seguidor vence 500 a 1000 ms
    M->>M: elección con 3 votos y no-op
    A-->>C: 200 RUNNING, attempt 1
    Note over M: el líder nuevo concede gracia de 7 s
    M->>S: inventario, L y W no responden
    Note over M: tras 5 s los da por perdidos
    M->>S: pull hacia los store vivos, set_replicas
    Note over M: vence el lease de W
    M->>M: expire_worker(W), assign J con attempt 2
    W2->>M: claim y started
    W2->>S: descarga del dataset y subida de models/J/2
    W2->>M: commit
    C->>A: GET /jobs/J
    A-->>C: 200 SUCCEEDED
```

| Momento aproximado | Qué pasa | Qué ve el cliente | Cifra de referencia |
|---|---|---|---|
| 0 | Mueren L y W | Error de conexión si usaba su `api` | — |
| ≈ 0,8 s (hasta ≈ 1,8 s) | Líder nuevo | Las peticiones a otro `api` esperan la elección | B2 nodos: mediana 0,81 s |
| Desde la elección | Los workers vivos siguen: su autoexpiración es de 5 s y la elección dura menos | Sus jobs no cambian | B3 P8 |
| Elección + ≥ 5 s | Reparación de los blobs que tenían copia en L o W | Nada | B4 R3: 7,9–8,5 s |
| ≈ 8 s | `attempt 2` en otro worker | `GET /jobs/J` sigue `RUNNING`, cambia `worker`, `started_at` se conserva | B3 P7: 7,85 s de mediana |
| + duración del entrenamiento | `commit` | `SUCCEEDED`, un solo modelo | — |

**Si W no estaba muerto** (solo aislado o congelado): se autoexpira a los 5 s y mata el runner; si aun así envía el `commit` del intento 1, recibe `409 stale_attempt` y su artefacto queda huérfano hasta que el reconciliador lo borra.

**Al volver L y W:** `meta` repite su WAL, entra como seguidor y recibe lo que le falta; el worker se registra con `incarnation+1`; el `store` conserva sus ficheros, que pasan a ser excedentes si ya se repararon; el `api` vuelve a responder y sus estadísticas reaparecen. Sin Pre-Vote, un nodo que vuelve puede forzar una elección extra (< 1,2 s). Un nodo que sigue lento puede forzar muchas (§5.5, punto 9).

**Cómo comprobarlo:** enviar `J` con clave; anotar líder y `worker`; `docker kill` de ambos; consultar desde otro nodo hasta `SUCCEEDED`. Debe cumplirse: 0 operaciones fallidas con un cliente que conmuta, exactamente un modelo para `J`, `attempt` = 2, los blobs registrados en 3 nodos vivos e inferencia correcta con el modelo nuevo.

### 5.4 Partición y heal

La partición no es parte del requisito de dos fallos, pero se diseñó y midió (3 | 2 y 4 | 1).

- La mayoría opera: 0 fallos de 88–90 (N1, líder en la mayoría) y de 100 (N2, líder en la minoría) [Medido].
- La minoría: `503` a los 5 s; inferencia con vista vieja hasta 30 s. Sus workers se autoexpiran y sus jobs se reasignan.
- Tras reparar: convergencia en 0,55–1,07 s (9 heals), hueco sin líder medio 694 ms [Medido].

### 5.5 Límites del requisito de dos fallos

1. **El subproceso de entrenamiento.** Si lo mata una señal, el job se reintenta (unos 7 s hasta la reasignación). Si la causa se repite, por ejemplo falta de memoria, agota los 3 intentos y queda `FAILED` (`max_attempts_exceeded`). Un runner que sale con un código de error sigue siendo terminal.
2. **La redundancia no se restaura sola.** Tras dos caídas, `meta` queda en 3/5 hasta que un operador reviva los procesos. Un tercer fallo antes de eso detiene las escrituras. `store` sí recupera RF = 3 solo.
3. **Ventana de reparación:** hasta ≈ 8,5 s con menos de 3 copias. Un tercer fallo ahí puede perder un blob.
4. **Elecciones largas:** si la mayoría pasa más de 5 s sin líder, cada worker mata su job y gasta uno de sus 3 intentos.
5. **Disco:** un `meta` con el WAL dañado queda fuera (consume un fallo de forma permanente). Reincorporar un nodo con el volumen vacío no está soportado: perdería su voto persistido [Diseño].
6. **Datos de origen:** registrar un dataset **nuevo** necesita el fichero en el `/seed/datasets` del nodo que atiende. En el despliegue es el mismo directorio del host montado en los 5. Una vez registrado, está replicado.
7. **Un solo host:** la independencia de fallos es la de los contenedores.
8. **Descarga del dataset con una sola réplica viva.** El worker prueba cada réplica una vez. Si dos de las tres cayeron, un error transitorio al leer la tercera deja el job `FAILED` (`dataset_unavailable`) sin reintento [Diseño, sin medir].
9. **Un nodo lento o con pérdida desestabiliza el liderazgo.** Con 300 ms de retraso en el tráfico saliente de un nodo (`f3`) hubo 14 cambios de líder en unos 52 s (mandato 3 → 72); con 20 % de pérdida (`f4`), 11 en 57 s [Medido, n = 1 cada uno]. Ninguna lectura falló, ningún lease venció y los jobs terminaron, pero cada cambio es una ventana sin líder en la que las escrituras esperan. Explicación probable [Suposición]: el plazo de RPC de 300 ms no alcanza para ese nodo, que deja de recibir latidos a tiempo y, sin Pre-Vote, sube el mandato y depone al líder. Se deja sin corregir: cambiar el núcleo de Raft a días de la entrega arriesga la safety.

---

## 6. Qué no se probó y qué predicciones fallaron

**No medido:** respuesta perdida y duplicados a nivel de red (F8 y F9), nodo lento por CPU, retraso o pérdida en el tráfico entrante o en varios nodos, duración de los huecos sin líder bajo `f3` y `f4`, arranque en frío de un `api` antes de acabar la precarga, el reparador bajo sobrecarga o con un `pull` colgado, partición unidireccional o por proceso, tres fallos (salvo comprobaciones de seguridad), `max_attempts` agotado y retiro de workers en el clúster.

**Predicciones falladas más relevantes:**

| Campaña | Predicción | Observado | Consecuencia |
|---|---|---|---|
| B4 R2 | Reparado en 6,2–9,2 s | Mediana 10,2 s, hasta 15,4 s | El tiempo dependía del backlog. Cambiado el reparador y repetido: 6,5–8,1 s |
| B5 P3.2 | `deploy` rápido | 6,4–7,7 s en frío | Precarga: 78,5 ms |
| B5 P7.2 | Inferencia sin esperar a `meta` | Cada petición esperaba 5 s | Modo degradado |
| B6 S2 | (predecía el defecto) | p95 36 s sin quórum | Límite de 16 peticiones en espera |
| 27 dic, revisión | El intento perdido podía reasignarse siempre | Con todos los workers afectados no quedaba hueco y los jobs no avanzaban | El intento perdido libera su hueco (`TestPlanTickReassignsWhenEveryWorkerLostItsAttempt`; en el clúster, cinco runners a la vez) |
| 27 dic, `f3` y `f4` | El job termina y el cliente no ve fallos | Se cumplió, pero con 14 y 11 cambios de líder, que ninguna predicción miraba | Límite declarado (§5.5, punto 9) |
| B6 C7.2 | La mayoría no cambia de líder | Un nodo con conectividad parcial lo depuso | Coste aceptado de no tener Pre-Vote |

**Sin explicar:** en una serie de partición con el instrumento defectuoso (`n1-20261226T113428`, el script movía los cinco nodos) un job terminó `FAILED` en `attempt = 2`, sin modelo. Se descarta:

- que agotara los intentos (van 2 de 3);
- que el agente informara como fallo una muerte que él provocó: `execute` y `report` (`internal/worker/agent.go`) no envían nada si el contexto está cancelado, que es lo que ocurre al autoexpirarse o ante un `revoke` [Diseño, leído en el código].

La explicación candidata es `dataset_unavailable` con los nodos incomunicados (§5.5) [Suposición]. Los registros guardados no contienen el `error_code`: el agente de entonces no lo escribía en su log (desde el 27 dic sí, evento `job_fail`). Esa serie no es evidencia de partición limpia, pero el caso queda abierto.

## 7. Seguridad

Un token estático por rol (`client`, `worker`, `node`), comparación en tiempo constante, `401/403`, nunca registrados. Solo protege la frontera interna: la API pública v1 sigue sin autenticación. HTTP en claro en una red privada; sin protección de repetición (F20 y F21 no se cubren). Los tres tokens comparten el entorno del contenedor. `joblib.load` ejecuta código: es aceptable solo porque los artefactos los produce el propio worker y se verifican contra `meta`.
