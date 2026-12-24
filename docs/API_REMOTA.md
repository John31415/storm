# STORM — API remota (Bloque 5): diseño y estado final

Estado: **CERRADO con el Bloque 5 (23 dic 2026).** Este documento se escribió **antes** del código; lo que sigue a la tabla de errata es el diseño original y
sirve como registro de lo que se decidió y por qué. Donde el código final difiere, **manda la errata**. Evidencia: `docs/EXPERIMENTOS_BLOQUE_5.md`; protocolo: `docs/PROTOCOLO.md` §13.
Etiquetas: **[Hecho]** verificado; **[Decisión]** elegido con razón; **[Suposición]** sin medir.

## Errata: diferencias entre el diseño original y lo implementado

| § | Diseño original | Implementado | Por qué |
|---|---|---|---|
| 3 | Adelgazar `JobRepository.update_if_status` y `ModelRepository.create` | **No se adelgazaron**; los repos remotos lanzan `NotSupportedByCluster` | Reescribir los contratos de SQLite/`FakeCluster` sin cambiar comportamiento; ningún servicio los usa |
| 3 | `add()` devuelve `None` | `JobRepository.add` y `DatasetRepository.add` devuelven el objeto guardado | El `created_at` lo fija `meta`; así POST y GET coinciden |
| 5 | `ArtifactStore.fetch(ArtifactRef)` y `ModelLoader.load(ArtifactRef)` sustituyen a `str` | `fetch` con implementación por defecto; `load(str \| ArtifactRef)` | No romper los 350 tests previos |
| 6 | ReadIndex + TTL 1000 + stale-if-error 30 s | **Añadido modo degradado**: tras un fallo, las peticiones no esperan a `meta`; un sondeo de fondo lo restablece | A7 midió que cada petición esperaba 5 s (13 inferencias en 25 s); A7′: 773 |
| 6 | — | **Precarga de scikit-learn** al arrancar (`STORM_API_PRELOAD_ML`) | A3 midió 6,4–7,7 s en el primer `deploy` de un proceso; con precarga 78,5 ms |
| 7 | `Idempotency-Key` «propuesta» | Implementada y medida (A5) | — |
| 8 | Fila `X-Storm-Stats-Missing` y canal `api↔api` «propuesta de enmienda §13» | Enmienda **escrita** (`PROTOCOLO.md` §13.2) | — |
| 9 | `cluster_unavailable`, `dataset_upload_failed`, `idempotency_key_conflict` propuestos | Implementados | — |
| 10 | Lista de variables | Añadidas `STORM_API_PRELOAD_ML` y `STORM_API_STATS_PEER_TIMEOUT_MS`; `STORM_API_DATASETS_SOURCE` confirmada | — |
| 12 | Retirar `LocalSink`/`LocalDatasets`, `internal/proto`, `training_tasks`, `task_registry`, `huerfanos.py` | **Python hecho** (`training_tasks`, `task_registry` y el paquete `execution`, tras portar 3 tests al runner). **Go y `huerfanos.py` pendientes** (se retiran al abrir el Bloque 6, tras ver `internal/worker/local.go`) | Se necesita ver los ficheros de Go que el paquete de código no incluía |
| 13 | Decisiones 1–6 pendientes | Todas tomadas con las recomendaciones; ver `docs/DECISIONES.md` «Actualización del Bloque 5» | — |
| 11 | Invariantes A1–A9 | Se añaden **A10** (modo degradado) y **A11** (`Idempotency-Key`); evidencia en `docs/FICHA_BLOQUE_5.md` §2 | — |

**Límites declarados al cierre:** el failover entre `api` es del cliente; la primera petición que descubre un corte de `meta` espera todavía 5 s; una lectura sin caché espera 5 s con `meta` sin quórum; la ventana tras arrancar un `api` (hasta que acaba la precarga) no está medida;
el plazo de transferencia del cliente de réplicas es por socket, no total; los tokens comparten el entorno del contenedor.

## 0. Hallazgos que cambian el plan (todos verificados)

| # | Hallazgo | Consecuencia |
|---|---|---|
| a | `httpx` está en el grupo `dev` de `pyproject.toml` y el `Dockerfile` instala con `uv sync --frozen --no-dev`. **En la imagen no hay `httpx`.** (El prompt decía «ya presente»: solo lo está en desarrollo.) | Cliente HTTP con la stdlib (`http.client`). No se toca `uv.lock`. |
| b | La suite Python pasa: **321 tests** (CONTEXTO decía 316), Python 3.11.15 vía `uv`. | Línea base: 321 verdes antes de tocar nada. |
| c | `cluster_up.sh` fija `STORM_DATASETS_ROOT=/data/dscache` (caché del **worker**) y `STORM_API_BACKEND=fake`. `Settings.datasets_root` lee esa misma variable: el `api` buscaría el fichero a registrar en la caché del worker. No se definen `STORM_META_ENDPOINTS` ni lista de `api` pares. | Variable nueva `STORM_API_DATASETS_SOURCE` (`/seed/datasets`, solo lectura) y cambios en `cluster_up.sh`. |
| d | `ArtifactStore.open_local(ref: str)` y `ModelLoader.load(artifact_ref: str)` reciben solo una cadena: no llevan **checksum ni réplicas**. Sin el checksum registrado en `meta` no se puede verificar la descarga contra la fuente de verdad. | Cambio de firma (§5). Toca tests de `JoblibModelLoader`, `DeploymentService` y `FakeCluster`. |
| e | `meta` ya devuelve `algorithm` dentro del modelo. `ModelService.describe` hoy hace una lectura extra (`jobs.get`) por modelo. | Se elimina esa lectura: menos ReadIndex. |
| f | `InferenceService.predict` → `DeploymentService.get_loaded` → `models.get(model_id)` **en cada petición**. Con un repositorio remoto, cada inferencia sería una lectura ReadIndex a `meta`. | Decisión de lectura para inferencia (§6). |
| g | El `id` del job lo genera el `api` **por petición pública**. La idempotencia existe solo en el salto `api→meta`. Un cliente que reintenta `POST /jobs` tras perder la respuesta crea **otro** job. | Hueco real frente a F8/F9 en el borde público (§7). |
| h | No existe canal `api↔api` en `PROTOCOLO.md` ni autenticación en la API pública (v1). Las estadísticas agregadas lo necesitan. | Enmienda de protocolo §13 propuesta (§8). |
| i | Llegaron los capítulos **8** y **12**, no m15/m04. El índice del curso tiene 12 capítulos (no hay «15»); m04 sería «RPC y fallos remotos». **Falta también el cap. 9** (replicación y consistencia), ya señalado en CONTEXTO §10. | Las decisiones de §2 y §6 se apoyan en el código y las medidas de B2–B4, **no** en esos capítulos. Los citaré solo después de leerlos. |
| j | El bundle no incluye `internal/proto`, ni los ficheros de `internal/worker` salvo `httpmeta.go`. No puedo ver `LocalSink`/`LocalDatasets` ni `proto.go`. | Me los pides abajo con el comando exacto (§12). |

## 1. Mapa: operación pública → `meta` / `store`

| API pública (v1, sin cambios de forma) | Contra `meta` | Contra `store` | Tipo |
|---|---|---|---|
| `POST /datasets` | `GET /v1/datasets` (pre-chequeo de nombre, solo optimización) + `POST /v1/datasets` | `PUT /v1/blobs/datasets/{id}/data` ×3 | escritura Raft + blob |
| `GET /datasets[/{id}]` | `GET /v1/datasets[/{id}]` | — | lectura ReadIndex |
| `POST /jobs` | `GET /v1/datasets/{id}` (valida existencia) + `POST /v1/jobs` | — | escritura Raft |
| `GET /jobs[/{id}]` | `GET /v1/jobs[/{id}]` | — | lectura ReadIndex |
| `GET /models[?name=]`, `GET /models/{id}` | `GET /v1/models[?name=]`, `GET /v1/models/{id}` | — | lectura ReadIndex |
| `POST /models/{id}/deploy` | `GET /v1/models/{id}` → (cargar artefacto) → `POST /v1/models/{id}/activate` | `GET /v1/blobs/models/…` (réplicas registradas primero) | lectura + blob + escritura |
| `POST /inference/{model_id}` | `GET /v1/models/{id}` según política §6 | solo si el artefacto no está en caché local | lectura con caché |
| `GET /inference/stats` | — (logs locales) | — | local + fan-out a `api` pares (§8) |
| `GET /workers` | `GET /v1/workers` | — | lectura ReadIndex |

## 2. Cliente de `meta` (Python, espejo de `HTTPMeta` de Go)

**[Hecho]** Reglas copiadas de `internal/worker/httpmeta.go`: lista ordenada (nodo propio primero, resto por `node_id`), se recuerda el último endpoint que respondió con autoridad; red o `503 not_leader`/`node_unavailable` ⇒ siguiente; `503 no_quorum` ⇒ el líder existe pero sin mayoría; cualquier 4xx ⇒ definitivo.

**[Decisión] Diferencia deliberada con Go:** el agente Go devuelve `no_quorum` al llamante porque él mismo repite en su bucle. El `api` atiende una petición HTTP síncrona, así que **reintenta dentro de la petición, con el mismo `id`, hasta un plazo**; agotado, lanza «resultado desconocido».

| Respuesta de `meta` | Lectura | Escritura (id estable) |
|---|---|---|
| 2xx | devolver | devolver (`200` = ya existía, `201` = nueva) |
| `503 not_leader`, `node_unavailable`, error de red/timeout | siguiente endpoint | siguiente endpoint |
| `503 no_quorum` | reintentar en la ronda siguiente | **resultado desconocido**: reintentar con el mismo id (seguro, §Invariante A1) |
| `503 queue_full` | — | **definitivo**, no se reintenta; job no creado (§9) |
| 4xx (`404`, `409`, `422`) | definitivo | definitivo |
| otros 5xx | siguiente endpoint | siguiente endpoint |

Una *ronda* recorre los 5 endpoints una vez; si ninguno da respuesta con autoridad, pausa y nueva ronda hasta el plazo.
Parámetros (todos por entorno): timeout por intento `STORM_API_META_TIMEOUT_MS`=**1000** (igual al RPC de `HTTPMeta`); plazo total `STORM_API_META_DEADLINE_MS`=**5000**; pausa entre rondas **200 ms**.
Razón del 5000 **[Suposición ⟂]**: DECISIONES B3 midió el peor hueco sin líder en ≈4,2 s (elección 2,2 + intento 1 + RPC 1); la mediana de elección fue 0,64–0,66 s (B2) y `create_job` esperó 0,5 s en R3. 5 s cubre el peor caso medido con poco margen; se valida con la prueba de líder caído (§11) y se ajusta si falla.
Concurrencia: FastAPI ejecuta los endpoints síncronos en un pool de hilos; el índice «último líder» va protegido con un `Lock`.
Cada petición propaga `X-Request-Id` y registra `event`, `request_id`, `peer`, `attempt_n` en un log JSON (campos de PROTOCOLO §3).

## 3. Repositorios remotos

**[Decisión] Los puertos se adelgazan para reflejar que `meta` gobierna las transiciones** (hoy sobran métodos que el `api` ya no puede ni debe ejecutar):

| Puerto | Cambio | Razón |
|---|---|---|
| `JobRepository` | Se elimina `update_if_status` (CAS del Bloque 1; `JobService` ya es solo lectura) | Las transiciones las hace `meta`; un `Remote` que lo implementara mentiría. |
| `ModelRepository` | Se elimina `create` (lo crea `meta` dentro de `commit`) | I4: no existe `Model` sin commit. `get_by_job_id` se resuelve con `job.model_id`; `get_active(name)` con `GET /v1/models?name=` filtrando `is_active`. |
| `DatasetRepository` | `add` recibe el `Dataset` ya con `blob_key`, `checksum`, `replicas` | Nuevos campos aditivos en la entidad (con valores por defecto: los tests existentes no cambian). |
| `Model` (dominio) | Gana `artifact: ArtifactRef | None` (`key`, `checksum`, `size`, `replicas`) y `algorithm` | Hallazgos d y e. |

`FakeCluster` conserva `create`/`update_if_status` **en su propia clase** (andamiaje de tests), no en el puerto.
Mapeo de errores de `meta` a excepciones de dominio: `dataset_not_found`→`DatasetNotFound`, `dataset_already_exists`→`DatasetAlreadyExists`, `job_not_found`→`None` en `get`, `model_not_found`→`ModelNotFound`, `queue_full`/`no_quorum` agotado/sin endpoints→`ClusterUnavailable`.

## 4. Registro de datasets desde el `api`

Flujo (PROTOCOLO §4.1, orden fijado en el Bloque 1):

1. Resolver y validar la ruta bajo `STORM_API_DATASETS_SOURCE` (reutiliza `DatasetService._resolve`: rechaza `..`, absolutas y enlaces que salen).
2. Generar `dataset_id` (UUID) **antes** de subir. Pre-chequeo opcional del nombre con `GET /v1/datasets` (evita subir 123 MB para recibir `409`; **no** es correctitud: decide `meta`).
3. Calcular SHA-256 y tamaño en streaming; `blob_key = datasets/{id}/data` (misma clave que `blobctl seed-dataset`).
4. Subir a 3 `store` con el cliente de réplicas (§5): RF=3 exacto, plazo 30 s, `409` definitivo.
5. `POST /v1/datasets` con `id, name, path, format, size_bytes, checksum, blob_key, replicas` (las que confirmaron).

| Fallo | Qué ocurre | Evidencia / invariante |
|---|---|---|
| `api` muere entre 4 y 5 | Blob sin dataset ⇒ huérfano; el reconciliador lo borra a los **10 min** (datasets) | R6b-análogo; B4 |
| `meta` sin quórum en 5 | Reintento con el mismo `id` hasta el plazo; después `503 cluster_unavailable`; si el comando sí se aplicó, el cliente ve `409 dataset_already_exists` al reintentar **[declarado, ver §7]** | `TestRegisterIdempotentSameId` |
| < 3 confirmaciones | `503 dataset_upload_failed` (código nuevo, aditivo); nada registrado; blobs parciales → huérfanos | espejo de `artifact_upload_failed` |
| Nombre duplicado | `409 dataset_already_exists` (v1); si el pre-chequeo no lo vio, el blob subido queda huérfano | decide `meta` |

## 5. Cliente de réplicas y `RemoteArtifactStore`

**[Hecho]** El algoritmo es el de `internal/blobclient/client.go` (PROTOCOLO §12.4). Orden de candidatos: nodo propio primero; el resto por `sha256(key + "\x00" + node_id)` ascendente **comparando bytes**, desempate por `node_id`.
**Falsación cruzada Go↔Python:** una tabla de vectores `(key, self, peers) → orden` generada por Python con `hashlib` y un test Go (`TestOrderVectors`) con la misma tabla. Si divergen, uno de los dos tests rojo. (Yo no puedo ejecutar Go: lo corres tú.)

- **Lectura (`fetch`)**: candidatos = réplicas registradas (en orden de `Order`) y luego el resto, descarga a `.part-*`, SHA-256 mientras se escribe, `os.replace` solo si coincide con el checksum **de `meta`**. Caché por contenido en `STORM_API_ARTIFACT_CACHE/<hex>.<ext>`: nunca está obsoleta (contenido inmutable).
- **Escritura (`put`)**: hilos en paralelo sobre los primeros candidatos sin confirmar; fallo ⇒ siguiente candidato; agotados, pausa `STORM_STORE_RETRY_MS` y reintento hasta `STORM_STORE_UPLOAD_DEADLINE_MS`; `409` definitivo; devuelve solo las réplicas que respondieron `201`/`200`.
- **[Decisión]** Firma nueva: `ArtifactStore.fetch(ref: ArtifactRef) -> Path` y `ModelLoader.load(artifact: ArtifactRef)`. `open_local(str)` queda solo en `FilesystemArtifactStore` (tests).

## 6. Serving: lectura de `meta` para inferencia (decisión pendiente de B2)

**Qué puede estar obsoleto y qué no.** El artefacto es inmutable y verificado por hash: una caché por `checksum` **no puede** estar obsoleta. Lo único que puede estar obsoleto es el **puntero «modelo activo»** (`is_active`).

| Opción | Ventaja | Coste |
|---|---|---|
| ReadIndex en cada inferencia | Linealizable | Una ronda de latidos por predicción y **inferencia indisponible sin quórum** |
| Lectura de seguidor (`?consistency=stale`) | Barata | **Sin cota de obsolescencia** (un seguidor aislado puede ir atrasado indefinidamente); PROTOCOLO la reserva a diagnóstico |
| Lease de líder | Lectura local en el líder | **No está implementada** en `meta` (solo ReadIndex); exige supuestos de reloj y cambios en Go que no puedo compilar aquí |
| **Elegida: ReadIndex + caché con TTL + «stale-if-error» acotado** | Cota explícita y medible; la inferencia sobrevive a una elección | Obsolescencia declarada (abajo) |

**[Decisión]** Por cada `model_id`, el `api` guarda `(vista del modelo, instante de lectura monotónico)`:
- Entrada con edad ≤ `STORM_API_ACTIVE_TTL_MS` (**1000 ⟂**) ⇒ se usa sin llamar a `meta`.
- Si no, lectura ReadIndex. Si `meta` falla (sin quórum, red) y la entrada tiene edad ≤ `STORM_API_ACTIVE_STALE_MAX_MS` (**30000 ⟂**) ⇒ se sirve la entrada vieja; si no, `503 cluster_unavailable`.
- `deploy` invalida la entrada local tras `activate` ⇒ **read-your-writes en el mismo `api`**.
- `TTL=0` ⇒ ReadIndex en cada petición (la opción linealizable): es la perilla que Fase 3 usará para comparar ambas curvas.

**Lo que se garantiza / no.** Siempre: nunca se sirve un modelo que **no haya sido activo** (el contenido es inmutable y el puntero solo toma valores que `meta` confirmó). Obsolescencia: tras `deploy` en el `api` A, el `api` B puede servir la versión anterior hasta `TTL` (+ una lectura); en un corte de `meta`, hasta `STALE_MAX`. Un `409 model_not_deployed` espurio sobre la versión nueva dura también ≤ TTL.
**Falsación:** `TestStalenessBoundedByTTL` (reloj inyectado) y la prueba de clúster «deploy en n1, predict en n2 hasta ver el cambio»: la mediana de convergencia debe ser ≤ TTL + una lectura.
Los valores 1000 y 30000 **no están medidos**: son punto de partida; el segundo debe superar la elección más larga observada (≈4,2 s) con margen.
**`deploy`** (garantía 5 de v1): descargar y cargar con `JoblibModelLoader` **antes** de `activate`; si falla, el puntero no cambia (`503 model_artifact_unavailable`).

## 7. Reintentos, duplicados y respuesta perdida en el borde público

**[Hecho]** Idempotencia `api→meta`: `create_job`, `create_dataset` por `id`; `activate` es un `set` del puntero (idempotente por construcción **[Suposición]**: se prueba en clúster llamándolo dos veces).
**[Hecho] Hueco:** el contrato v1 no tiene clave de idempotencia del cliente (hallazgo g).
**[Decisión propuesta, requiere tu visto bueno]** Cabecera **opcional y aditiva** `Idempotency-Key` en `POST /jobs`: `job_id = uuid5(ns, key)`. Misma clave y cuerpo ⇒ el mismo job (`200`); misma clave y cuerpo distinto ⇒ `409 idempotency_key_conflict`. Sin cabecera, comportamiento v1 intacto. **Alternativa:** declarar «el público es *at-least-once*» y probar F8/F9 solo en el salto `api→meta`. Recomiendo la cabecera: es el único modo de que F8 sea seguro de extremo a extremo y cuesta ~20 líneas.
Para `POST /datasets` un reintento tras respuesta perdida da `409` (el nombre ya existe): **se declara**, no se cambia (v1 lo prueba).

## 8. Estadísticas agregadas (consistencia eventual declarada)

**[Hecho]** Los logs de inferencia son SQLite local por nodo; el p95 de v1 se calcula sobre todas las filas, y **un p95 no se puede componer a partir de p95 por nodo**.
**[Decisión]** Endpoint interno `GET /internal/inference/samples?scope=local` → `[{model_id, latency_ms, success}]` (filas crudas; límite declarado: no escala a millones, igual que v1). El nodo que atiende `GET /inference/stats` recoge las suyas más las de los pares (en paralelo, timeout 1 s por par) y aplica la **misma** `_summary` de hoy ⇒ con un solo nodo el resultado es idéntico al de v1.
Auth: token de rol `node` en `Authorization` (enmienda **PROTOCOLO §13**: canal `api↔api`, solo lectura, `401/403` estándar). Pares: `STORM_API_PEERS`.
Si algún par no responde: se omite y se informa en la cabecera aditiva `X-Storm-Stats-Missing: n3,n4`; el cuerpo mantiene el formato v1. Los logs de un nodo caído reaparecen cuando vuelve (el SQLite está en su volumen). **Falsación:** `TestStatsEqualsSingleNodeUnion` (propiedad: agregado = unión) y la prueba de clúster con un `api` caído.

## 9. Errores normalizados `{"error","detail"}`

| Situación | HTTP | `error` | Nota |
|---|---|---|---|
| `queue_full` en `POST /jobs` | 503 | `submission_failed` | con `job_id`; **job no creado** |
| `no_quorum` agotado en `POST /jobs` | 503 | `submission_failed` | con `job_id`; **el job PUEDE existir**: `GET /jobs/{job_id}` lo resuelve (por eso v1 devuelve el id). Se declara en `detail`. |
| Lectura/escritura sin líder tras el plazo | 503 | `cluster_unavailable` (nuevo, aditivo) | `ClusterUnavailable` ya existe en el dominio |
| < 3 réplicas al registrar dataset | 503 | `dataset_upload_failed` (nuevo) | |
| Artefacto ilegible en todas las réplicas | 503 | `model_artifact_unavailable` (v1) | |
| `409`/`404`/`422` de `meta` | los mismos | los mismos códigos | traducción 1:1 |
| Texto de `meta` | — | — | el `detail` no es contrato; el `error` sí (H5) |

## 10. Configuración y tokens

| Variable | Valor en el clúster | Uso |
|---|---|---|
| `STORM_API_BACKEND` | `cluster` (por defecto) | `fake` solo en tests; se elimina de `cluster_up.sh` |
| `STORM_META_ENDPOINTS` | 5 `host:7001`, nodo propio primero | cliente de `meta` |
| `STORM_STORE_PEERS` | ya definido | cliente de réplicas (formato **por verificar**: `peers_for` en `cluster_env.sh`) |
| `STORM_TOKEN_CLIENT` | ya definido | `api`→`meta` y `api`→`store` (matriz de roles: `client` escribe `datasets/*`, lee `datasets/*` y `models/*`) |
| `STORM_TOKEN_NODE` | ya definido | solo `api↔api` (§8) |
| `STORM_API_DATASETS_SOURCE` | `/seed/datasets` | **nuevo** (hallazgo c) |
| `STORM_API_ARTIFACT_CACHE` | `/data/artifacts` | **nuevo** nombre; hoy `STORM_ARTIFACTS_ROOT` |
| `STORM_API_META_TIMEOUT_MS`, `_DEADLINE_MS`, `STORM_API_ACTIVE_TTL_MS`, `_STALE_MAX_MS`, `STORM_API_PEERS` | ver arriba | **nuevos** |

Los tokens nunca se registran. **No cubre** confidencialidad ni repetición (F20/F21), igual que en B1.

## 11. Invariantes y cómo se falsarían

| # | Invariante | Dónde | Test que la falsaría |
|---|---|---|---|
| A1 | Un reintento interno tras `no_quorum` no duplica un job | `id` estable + `create_job` idempotente en `meta` (B2) | Servidor falso: `no_quorum` tras aplicar; el reintento devuelve el mismo job; conteo = 1 |
| A2 | El `api` nunca carga bytes cuyo SHA-256 ≠ el registrado en `meta` | `RemoteArtifactStore.fetch` | Réplica que sirve bytes distintos ⇒ se descarta y se prueba la siguiente; todas malas ⇒ `ArtifactUnavailable` y **ningún fichero en caché** |
| A3 | `deploy` fallido no cambia el activo | `DeploymentService.deploy`: cargar antes de `activate` | Artefacto ilegible ⇒ el puntero en `meta` sigue igual |
| A4 | Tras `deploy` en un `api`, ese mismo `api` infiere con la versión nueva | invalidación local tras `activate` | `TestDeployThenPredictSameApi` (con `TTL` alto) |
| A5 | Obsolescencia del puntero ≤ `TTL` en operación normal, ≤ `STALE_MAX` sin `meta` | caché con reloj | `TestStalenessBoundedByTTL`; `TestStaleIfErrorExpires` |
| A6 | `queue_full` ⇒ no existe el job | `meta` (B3) + mapeo | 16 aceptados / 14 `queue_full` (B3-P5) y el `GET` de los rechazados da `404` |
| A7 | Un dataset registrado tiene ≥3 réplicas | `meta` (I4 de B4) | Registrar con 2 ids ⇒ `422 insufficient_replicas` (ya probado en Go) |
| A8 | Estadísticas de N nodos = estadísticas de la unión de sus logs | `_summary` compartida | Propiedad con semillas, 1–5 nodos |
| A9 | El orden de candidatos Python = Go | `Order` | Vectores cruzados (§5) |

## 12. Retirada de código muerto y deuda `proto`

| Elemento | Propuesta | Verificado |
|---|---|---|
| `training_tasks.py`, `task_registry.py` y sus 2 tests | **Retirar.** No dependen de Ray, solo se usan entre sí; conservarlos invita a la pregunta «¿Ray vuelve por la puerta de atrás?» | `grep` en `src`/`tests`: solo ellos y sus tests |
| `FilesystemArtifactStore`, `FakeCluster`, `STORM_API_BACKEND=fake` | **Conservar solo para tests**; sacar `fake` del camino de producción (`create_node_app` falla si `backend != cluster` salvo `STORM_ALLOW_FAKE_BACKEND=1`) | uso en `tests/unit` |
| `LocalSink`, `LocalDatasets` (Go) | **Retirar** | **Falta**: no están en el bundle. Pásame: `git --no-pager grep -n 'LocalSink\|LocalDatasets' -- '*.go'` |
| `scripts/huerfanos.py` | **Retirar** (su función es el reconciliador de `meta`) | no está en el bundle: `ls scripts/huerfanos.py` |
| `internal/proto` | Decisión tras ver: `git --no-pager grep -n 'internal/proto' -- '*.go'` y `wc -l internal/proto/*.go`. Mi inclinación: **eliminarlo** si solo lo importan tests (el contrato vive en `PROTOCOLO.md` y en los structs de `meta`) | **Falta** |

## 13. Decisiones que necesito de ti antes de escribir código

1. **Cliente HTTP con la stdlib** (hallazgo a). Alternativa: mover `httpx` a dependencias y regenerar `uv.lock` (requiere red y cambia la imagen).
2. **Política de lectura de inferencia** (§6): ReadIndex + TTL 1000 ms + stale-if-error 30 s. ¿Aceptas la obsolescencia declarada?
3. **`Idempotency-Key` opcional** en `POST /jobs` (§7) vs declarar *at-least-once*.
4. **Cambio de firmas** `ArtifactStore.fetch(ArtifactRef)` / `ModelLoader.load(ArtifactRef)` y adelgazar `JobRepository`/`ModelRepository` (§3, §5).
5. **Enmienda PROTOCOLO §13** (canal `api↔api` con token `node`) y los códigos aditivos `cluster_unavailable`, `dataset_upload_failed`, `idempotency_key_conflict`, cabecera `X-Storm-Stats-Missing`.
6. **Retirada** de lo listado en §12.

**Riesgo de plazo (límite 25 dic, 5 días).** El camino crítico es: cliente de `meta` → repositorios → cliente de réplicas → registro de datasets → serving → prueba de clúster. Las estadísticas agregadas y la `Idempotency-Key` son recortables sin romper el contrato v1 (se declararían como límite). Todo cambio en Go (cabeceras de `cluster_up.sh`, test de vectores, retirada de `LocalSink`) pasa por tu máquina: lo mantengo mínimo.
