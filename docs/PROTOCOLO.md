# STORM — Protocolo de la frontera Python ↔ Go (v2-draft, Bloque 1)

Estado: **borrador a congelar al cierre del Bloque 1**. Etiquetas: **[Hecho]** verificado en el repo o en el contrato v1; **[Decisión]** elegido aquí, con razón; **[Suposición]** por validar en el bloque indicado.

Transporte: `net/http` + JSON (UTF-8). Sin gRPC ni librerías de coordinación. Fechas en RFC 3339 UTC.

---

## 1. Identidades

Regla (m00 §3): **ID lógico ≠ PID ≠ dirección**. Un PID nunca viaja en el protocolo.

| Identidad | Forma | Quién la genera | Propósito |
|---|---|---|---|
| `node_id` | `n1`…`n5`, fijo por configuración | Operador (`STORM_NODE_ID`) | Identifica el nodo lógico. Un worker por nodo ⇒ `worker == node_id` |
| `addr` | `host:puerto` por proceso | Configuración (`STORM_META_PEERS` o `STORM_STORE_PEERS`) | Dónde intentar *ahora*. Puede cambiar sin cambiar `node_id` |
| `incarnation` | entero ≥ 1, creciente por `node_id` | **`meta`** al aceptar `register` (contador confirmado por Raft) | Distinguir la instancia actual de un worker de otra anterior (m05 §23). Evita persistencia local del contador |
| `job_id` | UUIDv4 | **El cliente (`api`)** | Clave de idempotencia de `POST /v1/jobs` |
| `attempt` | entero ≥ 1 | `meta` al (re)asignar | Token de fencing: `(job_id, attempt)` |
| `request_id` | cadena opaca | Quien origina la petición; se propaga en `X-Request-Id` | Correlación de logs entre procesos (m00 §6) |
| `term` | entero | `meta` (Raft) | Solo en logs y respuestas de `meta` |

**[Decisión]** `execution_id = job_id` (CONTEXTO §7). El campo deja de ser un identificador separado.

---

## 2. Roles y tokens

Cabecera: `Authorization: Bearer <token>`. Un token por rol, de entorno:

| Rol | Variable | Quién lo presenta | Qué puede hacer |
|---|---|---|---|
| `client` | `STORM_TOKEN_CLIENT` | `api` hacia `meta` y `store` | Endpoints §4 y lectura/escritura de blobs de dataset |
| `worker` | `STORM_TOKEN_WORKER` | `worker` hacia `meta` y `store` | Endpoints §5, blobs de artefactos |
| `node` | `STORM_TOKEN_NODE` | `meta`↔`meta`, `store`↔`store`/`meta` | Raft interno y reparación |

- **Respuesta:** token ausente/inválido → `401 unauthenticated`; rol sin permiso → `403 forbidden`.
- **[Hecho]** El contrato v1 no tiene autenticación en la API pública; estos tokens protegen solo la frontera interna. La API pública de `storm-api` sigue abierta (v1).
- **Límite honesto:** tokens estáticos sobre HTTP en claro, dentro de una red Docker privada. No hay confidencialidad ni protección contra repetición (F20/F21 no se cubren; se declara en el informe).
- Los tokens **nunca se registran** en logs.

---

## 3. Convenciones comunes

**Errores internos** (mismo formato que v1): `{"error": "<código>", "detail": "<texto>"}`; texto libre solo informativo, el código es el contrato.

**Líder de `meta`** [Decisión]: un `meta` que no es líder responde `503` con `{"error":"not_leader","leader":{"node_id":"n3","addr":"..."}}` (o `"leader": null` si no se conoce) y la cabecera `X-Storm-Leader`. El cliente reintenta contra el líder indicado o prueba el siguiente endpoint de su lista. *Razón:* redirecciones 307 en POST dependen de cómo cada cliente HTTP reenvíe cuerpo y cabeceras; el rechazo explícito es predecible y testeable. **[Suposición]** Si el reenvío transparente resulta necesario, se evalúa en el Bloque 2.

**Lecturas** [Decisión, a confirmar en Bloque 2]: `GET` de jobs/modelos/datasets son linealizables (las sirve el líder). Parámetro opcional `?consistency=stale` para lecturas de seguidor (solo diagnóstico).

**Idempotencia**: toda mutación lleva una clave natural (`job_id`, `(job_id, attempt)`, `dataset_id`, `key` de blob). Repetir la misma petición con el mismo cuerpo devuelve el mismo resultado; con cuerpo distinto → `409`.

**Logs estructurados (JSON, una línea):** campos mínimos `ts`, `level`, `node_id`, `component` (`meta|store|worker|api|nodeinit`), `event`, `request_id`; cuando existan: `job_id`, `attempt`, `term`, `peer`, `error_code`.

**Timeouts y plazos:** todos configurables por entorno. Los valores por defecto se **justifican en el bloque que los usa** (3: lease y heartbeat; 2: elección Raft). Hasta entonces, cualquier número del documento es provisional y está marcado `⟂`.

**Sondeo de vida:** todo proceso Go responde GET /healthz sin autenticación. Solo prueba que el proceso está vivo y atiende HTTP. Puertos por nodo: meta 7001, store 7002, worker 7003, API 8000.

---

## 4. `api` → `meta` (rol `client`)

Prefijo `/v1`. Las representaciones reproducen el contrato v1; los campos nuevos son **aditivos**.

### 4.1 Datasets

| Método y ruta | Cuerpo | Respuesta |
|---|---|---|
| `POST /v1/datasets` | `{"id","name","path","format","size_bytes","checksum","blob_key"}` (`id` lo genera `api`) | `201` dataset. Mismo `id` y cuerpo → `200`. `name` duplicado con otro `id` → `409 dataset_already_exists` |
| `GET /v1/datasets` | — | `200` lista |
| `GET /v1/datasets/{id}` | — | `200` / `404 dataset_not_found` |

**[Decisión]** El orden en `api` es: leer el archivo → subirlo a `store` (§6) → registrar en `meta` con `blob_key` y `checksum`. Si `meta` falla tras subir el blob, queda un blob huérfano sin dataset (lo limpia el reconciliador, Bloque 4). `path` se conserva (registro por ruta relativa, aprobado en Fase 1).

### 4.2 Jobs

| Método y ruta | Cuerpo | Respuesta |
|---|---|---|
| `POST /v1/jobs` | `{"id","dataset_id","algorithm","params"}` | `201` job `PENDING`. Mismo `id` y cuerpo → `200` con el job actual. Mismo `id`, cuerpo distinto → `409 job_id_conflict`. Dataset inexistente → `404 dataset_not_found` |
| `GET /v1/jobs` | — | `200` lista |
| `GET /v1/jobs/{id}` | — | `200` / `404 job_not_found` |

Representación del job (v1 + campos nuevos marcados con +):

```json
{
  "id": "uuid", "dataset_id": "uuid", "algorithm": "mlp", "params": {},
  "status": "PENDING|RUNNING|SUCCEEDED|FAILED",
  "created_at": "...", "started_at": null, "finished_at": null,
  "error": null, "metrics": null, "model_id": null,
  "attempt": 0,            // +  0 = nunca asignado
  "worker": null,          // +  node_id del último worker asignado
  "error_code": null       // +  código estable de §8; "error" queda como texto informativo
}
```

**[Hecho]** El `api` sigue validando algoritmo y parámetros (`InvalidJobParams`, `AlgorithmNotAvailable`) **antes** de llamar a `meta`. `meta` no conoce los parámetros de cada algoritmo.

**`started_at` / `finished_at`:** instantes reales del worker (reportados en `started` y `commit`/`fail`), no de la consulta. Resuelve H4.

### 4.3 Modelos

| Método y ruta | Respuesta |
|---|---|
| `GET /v1/models?name=` · `GET /v1/models/{id}` | `200` / `404 model_not_found` |
| `POST /v1/models/{id}/activate` | `200` modelo activo. Atómico: desactiva el anterior del mismo `name`. `404 model_not_found` |

**[Hecho]** No hay `POST /v1/models`: el modelo lo crea `meta` dentro del comando que confirma el job (§5.5). `name`, `version` e `is_active` los asigna `meta`.

El `api` valida que el artefacto carga (`JoblibModelLoader`) **antes** de llamar a `activate` (garantía 5 del contrato v1). `artifact_path` del modelo pasa a ser la `blob_key`.

### 4.4 Workers

`GET /v1/workers?status=ALIVE|DEAD` → `[{"hostname","status","cpus_total"}]`. **[Hecho]** Mantiene el formato v1 (`hostname` = `node_id`). Estados: `ALIVE`, `SUSPECT` se muestra como `ALIVE`, `DEAD`. Los muertos se retiran tras un período `⟂` (H8).

---

## 5. `worker` → `meta` (rol `worker`)

Todas las peticiones llevan `node_id` e `incarnation` (excepto `register`). Una `incarnation` menor que la registrada → `409 stale_incarnation` (la instancia debe terminar o re-registrarse).

### 5.1 `POST /v1/workers/register`
Cuerpo: `{"node_id","addr","cpus"}`.
Respuesta `200`: `{"incarnation": 8, "heartbeat_ms": ⟂, "lease_ms": ⟂}`.
Efecto (comando Raft): `incarnation = anterior + 1`; los jobs que tenía ese `node_id` con incarnation anterior pasan a reasignables. Resuelve H10.

### 5.2 `POST /v1/workers/heartbeat`
Cuerpo: `{"node_id","incarnation","running":[{"job_id","attempt"}]}`.
Respuesta `200`: `{"revoke":[{"job_id","attempt"}]}`: trabajos que el worker debe abandonar (su lease ya no es suyo).
Efecto: renueva el lease de cada `(job_id, attempt)` listado que siga vigente. **[Decisión]** El heartbeat renueva *a la vez* la vida del worker y la lease de sus jobs: un solo canal, una sola señal. La separación de H3 (fallo de tarea ≠ fallo de membresía) se mantiene porque el lease de un job puede expirar sin que el worker se declare `DEAD`.

### 5.3 `POST /v1/workers/claim`
Cuerpo: `{"node_id","incarnation","free_slots": 1}`.
Respuesta: `200 {"assignments":[{"job_id","attempt","dataset":{"id","blob_key","checksum","format"},"algorithm","params","lease_expires_at"}]}` o `204`.
**[Decisión]** El líder de `meta` *decide* la asignación (política: menos carga primero, Bloque 3); `claim` solo la entrega. El worker no elige jobs.

### 5.4 `POST /v1/jobs/{job_id}/started`
Cuerpo: `{"node_id","incarnation","attempt","started_at"}`. `PENDING→RUNNING`. Idempotente.
Para un attempt > 1 sobre un job ya RUNNING es un no-op (200): started_at conserva el primer inicio real.

### 5.5 `POST /v1/jobs/{job_id}/commit`
Cuerpo:
```json
{"node_id":"n2","incarnation":8,"attempt":2,"finished_at":"...",
 "artifact":{"key":"models/<job_id>/2/model.joblib","checksum":"sha256:…","size":123,"replicas":["n1","n2","n4"]},
 "metrics":{"accuracy":0.95}}
```
Respuesta: `200` job `SUCCEEDED` · `409 stale_attempt` · `409 job_already_terminal` (misma `attempt` y mismo `checksum` → `200` idempotente).
Efecto (**un único comando Raft**): CAS `RUNNING→SUCCEEDED` con `attempt` actual, crea el `Model` (versión `max+1` por nombre, activo) y registra `artifact`. **Si el commit se aplica, el modelo y su artefacto registrado existen; si no, ninguno.** Resuelve H2 por construcción.
Precondición: `meta` **no** verifica el contenido del blob; el worker solo reporta `replicas` que `store` confirmó (§6). Quien reconcilia es el reparador (Bloque 4).

### 5.6 `POST /v1/jobs/{job_id}/fail`
Cuerpo: `{"node_id","incarnation","attempt","finished_at","error_code","error"}`. `RUNNING→FAILED` si `attempt` coincide; `409 stale_attempt` si no. Un fallo de un attempt antiguo **no** afecta al actual.

### 5.7 Reasignación (interna a `meta`, sin endpoint)
Lease expirada o worker `DEAD` ⇒ `attempt+1`, el job conserva su estado (RUNNING si ya había empezado), con attempt+1 y otro worker; started_at se conserva. **[Decisión]** `max_attempts` configurable `⟂`; al agotarse → `FAILED` con `error_code="max_attempts_exceeded"`.
**Fencing:** cualquier `started|commit|fail` con `attempt` ≠ actual se rechaza con `409 stale_attempt`. El artefacto se escribe en `models/{job_id}/{attempt}/…`, de modo que dos attempts nunca se pisan.

---

## 6. `api` / `worker` → `store`

| Método y ruta | Cabeceras / cuerpo | Respuesta |
|---|---|---|
| `PUT /v1/blobs/{key}` | `X-Checksum: sha256:<hex>`, cuerpo binario | `201` creado · `200` ya existía con el mismo checksum · `409 blob_conflict` si existe con otro checksum · `422 checksum_mismatch` si el contenido recibido no coincide |
| `GET /v1/blobs/{key}` | — | `200` binario + `X-Checksum` · `404 blob_not_found` |
| `HEAD /v1/blobs/{key}` | — | `200` con `X-Checksum` y `Content-Length` · `404` |

`key`: segmentos `[a-z0-9._-]` separados por `/`; sin `..`. Ejemplos: `datasets/{dataset_id}/data`, `models/{job_id}/{attempt}/model.joblib`.

**[Decisión]** Blobs inmutables. Escritura local = fichero temporal + `fsync` + `rename`; solo entonces responde `201`. Un `store` confirma *su copia local*; **la durabilidad (RF=3) la declara `meta` al registrar `replicas`** en el commit (Bloque 4). Cómo el cliente replica en 3 `store`: lo fija el Bloque 4; aquí solo se fija que el cliente elige réplicas y reporta cuáles confirmaron.

---

## 7. `worker` (Go) → entrenamiento (Python)

Subproceso: `python -m storm.worker.run`.

- **stdin** (JSON): `{"job_id","attempt","algorithm","params","dataset_path","output_dir"}`. `dataset_path` es relativo a `STORM_DATASETS_ROOT`, donde el agente dejó el dataset materializado desde `store`.
- **stdout**: **una sola línea** JSON: `{"ok":true,"metrics":{…},"artifact_file":"model.joblib"}` o `{"ok":false,"error_code":"training_error","error":"…"}`.
- **stderr**: logs (no se interpretan).
- **Código de salida:** `0` si respondió `ok:true/false` con formato válido; ≠0 o salida inválida ⇒ el agente informa `error_code="runner_crashed"`.
- El modelo se escribe en `output_dir`; el runner **no** conoce `store` ni `meta` (separación de responsabilidades).
- Si la lease se pierde, el agente mata el subproceso (`SIGKILL`).

---

## 8. Códigos de error normalizados

**Jobs (`error_code`)**: texto estable, el campo `error` ya no es contrato (resuelve H5).

| `error_code` | Cuándo |
|---|---|
| `training_error` | El algoritmo lanzó una excepción |
| `dataset_unavailable` | El worker no pudo materializar el dataset |
| `artifact_upload_failed` | No se confirmó el nº mínimo de réplicas del artefacto |
| `runner_crashed` | El subproceso Python terminó mal o con salida inválida |
| `worker_lost` | Lease expirada con worker `DEAD` y sin reintentos restantes |
| `max_attempts_exceeded` | Se agotaron los reintentos |

Si el clúster rechaza el envío no se crea ningún job; el cliente recibe 503 submission_failed (API pública).

**API pública:** sin cambios respecto a FASE1 §4.3. `submission_failed` (503) conserva `job_id`.

**Internos (frontera):** `unauthenticated` (401), `forbidden` (403), `not_leader` (503), `stale_attempt` (409), `stale_incarnation` (409), `job_id_conflict` (409), `job_already_terminal` (409), `blob_conflict` (409), `blob_not_found` (404), `checksum_mismatch` (422), `no_quorum` (503: `meta` sin mayoría; el cliente reintenta).

---

## 9. Qué queda abierto

| # | Pregunta | Bloque |
|---|---|---|
| 1 | Valores y justificación de `heartbeat_ms`, `lease_ms`, `max_attempts`, retiro de muertos | 3 |
| 2 | Lectura de `meta` para inferencia: líder, lease de líder o seguidor | 2 |
| 3 | Forma exacta de la escritura en 3 `store` y de la promoción/limpieza de huérfanos | 4 |
| 4 | Representación Python exacta de la respuesta de `GET /jobs` (hoy desconocida: `src/storm/api/schemas.py` no existe; ver dónde viven los modelos de respuesta) | 1, paso 2a |
| 5 | Si el profesor acepta subir el dataset a `store` y entrenar en subproceso Python | consulta pendiente |

---

## 10. Cómo se probaría o falsaría (resumen)

| Garantía | Dónde se implementa | Invariante | Prueba que la falsaría |
|---|---|---|---|
| Un modelo reconocido tiene artefacto registrado | Comando `commit` en `meta` (§5.5) | `Model` existe ⇒ `job.status=SUCCEEDED ∧ artifact registrado` | Matar el líder durante `commit`; tras la elección, comprobar que no hay modelo sin job `SUCCEEDED` ni al revés |
| Un attempt obsoleto no pisa al actual | Fencing en `meta` (§5.7) | Solo `attempt` actual puede mutar el job | Reasignar un job, hacer que el attempt 1 envíe `commit`: debe ser `409 stale_attempt` |
| Un solo modelo activo por nombre | Comando `activate`/`commit` en `meta` | `|{m: m.name=n ∧ m.is_active}| ≤ 1` | Dos `activate` concurrentes sobre el mismo nombre |
| Envío idempotente | `POST /v1/jobs` por `job_id` | Mismo `id` ⇒ un solo job | Repetir el POST tras perder la respuesta (F8, F9) |
---

## 11. Enmiendas del Bloque 3 (19 dic 2026) — **mandan sobre §5 y §8**

Verificadas contra `internal/meta/{server,worker_server,errors}.go`. Etiquetas: **[Hecho]** comprobado en el código o en el clúster; **[Decisión]** fijado en `docs/WORKERS.md`.

### 11.1 `worker` → `meta` (sustituye los cuerpos de §5.1–§5.3)

| Ruta | Cuerpo | Respuesta |
|---|---|---|
| `POST /v1/workers/register` | `{"node_id","addr","cpus","slots","nonce"}`. `node_id`, `addr` y `nonce` obligatorios; `cpus` y `slots` enteros ≥ 1 (`slots` por defecto 1); ningún campo > 256 caracteres | `200 {"node_id","incarnation","heartbeat_ms","lease_ms"}`. Validación fallida → `422 validation_error`. Es una escritura Raft |
| `POST /v1/workers/heartbeat` | `{"node_id","incarnation","running":[{"job_id","attempt"}]}` | `200 {"revoke":[…]}`. `409 stale_incarnation` · `409 worker_not_alive` · `404 worker_not_found`. **Es una lectura linealizable (ReadIndex)** que actualiza la memoria del líder: un líder depuesto en minoría no puede renovar leases |
| `POST /v1/workers/claim` | `{"node_id","incarnation","free_slots","running":[…]}` | `200 {"assignments":[{"job_id","attempt","dataset":{"id","blob_key","checksum","format","path"},"algorithm","params","lease_expires_at"}]}` o `204` sin cuerpo si no hay nada. `dataset.path` es **provisional** hasta `store` (Bloque 4). `running` evita reentregar lo que el worker ya conoce. También es lectura |

- **[Hecho]** `nonce`: el agente genera uno por intento de arranque y lo repite hasta que `register` tenga éxito; mismo `(node_id, nonce)` devuelve la misma `incarnation`.
- **[Decisión]** `heartbeat_ms` y `lease_ms` los impone el líder en `register`; el agente adopta `heartbeat_ms`. La autoexpiración del agente (`worker_self_ms`) es local y **no** viaja por el protocolo.
- `started`, `commit` y `fail` comprueban `attempt` **e** `incarnation`: `409 stale_attempt`, `409 stale_incarnation`, `409 worker_not_alive`, `409 job_already_terminal`. Un 4xx es definitivo para el agente; un 503 (`no_quorum`) es resultado **desconocido** y el agente repite el mismo evento (idempotente).

### 11.2 `api` → `meta`

- `POST /v1/jobs` puede responder **`503 queue_full`** («la cola de espera ya tiene N jobs (tope M)») cuando hay `max_queue` jobs sin asignación válida. Reintentar un `create_job` ya existente no consume cola. **[Decisión]** La API Python lo traducirá a `503 submission_failed` sin crear job (Bloque 5); el contrato v1 no cambia.
- `GET /v1/workers` devuelve los miembros reales (`hostname`=`node_id`, `status` `ALIVE`/`DEAD`, `cpus_total`).
- El job muestra `worker` y `attempt ≥ 1` **ya en `PENDING`** desde que el líder lo asigna (`assign` no cambia el estado); `started_at` lo pone el worker en `started`. Reasignar no cambia el estado y conserva `started_at`.
- `GET /v1/status` (rol `client`): diagnóstico local de la réplica; **no** linealizable y **no** parte del contrato v1.

### 11.3 Códigos de error (completan §8)

| Código | HTTP | Cuándo |
|---|---|---|
| `stale_incarnation` | 409 | La `incarnation` no es la vigente de ese `node_id` |
| `worker_not_alive` | 409 | Misma `incarnation`, pero el worker ya fue declarado `DEAD` |
| `worker_not_found` | 404 | `node_id` sin registrar (o retirado) |
| `queue_full` | 503 | La cola de espera alcanzó `max_queue` |
| `validation_error` | 422 | Cuerpo inválido en las rutas de worker y de `meta` |
| `invalid_transition`, `invalid_command` | 409 / 422 | Ver `docs/RAFT.md` §12 |

### 11.4 Comandos internos sin ruta HTTP

`assign{job_id, worker, worker_incarnation, from_attempt}` (compare-and-set), `expire_worker`, `retire_worker` y `abandon` (el líder agota `max_attempts`: `FAILED` con `error_code="max_attempts_exceeded"`). **`worker_lost`** se usa cuando el lease expira y el worker está `DEAD` sin reintentos restantes; el criterio exacto está en `docs/WORKERS.md` §5.

### 11.5 Lo que cierra esta enmienda de §9

El punto 1 de §9 (valores de `heartbeat_ms`, `lease_ms`, `max_attempts`, retiro de muertos) queda resuelto: `docs/WORKERS.md` §6. Siguen abiertos el 3 (forma de la escritura en 3 `store`; Bloque 4) y el 5 (consulta al profesor).

---

## 12. Enmiendas del Bloque 4 (20 dic 2026) — **mandan sobre §4.1, §5.5 y §6**

Verificadas contra `internal/store/server.go`, `internal/meta/{server,worker_server,replicas,commands}.go` y el clúster real (`docs/EXPERIMENTOS_BLOQUE_4.md`). Diseño completo: `docs/STORE.md`.

### 12.1 `store` (sustituye a §6)

| Ruta | Rol | Respuesta |
|---|---|---|
| `PUT /v1/blobs/{key...}` + `X-Checksum: sha256:<hex>`, cuerpo binario en streaming | ver matriz | `201` creado · `200` ya existía con el mismo checksum · `409 blob_conflict` · `422 checksum_mismatch` · `422 validation_error` (clave inválida o falta `X-Checksum`) · `413 blob_too_large` |
| `GET /v1/blobs/{key...}` (`HEAD` solo cabeceras) | ver matriz | `200` binario + `X-Checksum` + `Content-Length` · `404 blob_not_found` · `500 blob_corrupt` (el fichero se aparta; la siguiente lectura da 404). El `store` recalcula el hash del cuerpo antes de servirlo |
| `DELETE /v1/blobs/{key...}` + `X-Checksum` | `node` | `204` · `404` · `409 blob_conflict` si el checksum no coincide |
| `POST /v1/pull/{key...}` `{"from":"n3","checksum":"sha256:…"}` | `node` | `201`/`200` · `409 blob_conflict` · `422 checksum_mismatch` (el origen sirvió otros bytes: no queda nada) · `502 source_unavailable`. (Go 1.22 no admite sufijo tras `{key...}`) |
| `GET /v1/inventory[?prefix=]` | `node` | `200 {"node_id","blobs":[{"key","size","checksum","age_ms"}]}`. `age_ms` lo calcula el propio `store` con su reloj |

**Matriz de roles:** `worker` escribe `models/*` y lee `datasets/*` y `models/*`; `client` escribe `datasets/*` y lee `datasets/*` y `models/*`; `node` todo. Otra combinación → `403 forbidden`. Claves: segmentos `[a-z0-9._-]`; los nombres que empiezan por `.tmp-` o `.corrupt-` están reservados. Fichero en disco: cabecera de 83 bytes + cuerpo, publicado con `link(2)`.

### 12.2 `meta`: réplicas (aditivo, v1 intacto)

- `POST /v1/datasets` acepta `replicas: ["n1","n3","n4"]`. Con `blob_key` no vacío exige ≥ `STORM_META_MIN_REPLICAS` (3) ids **distintos** y conocidos → `422 insufficient_replicas` (conteo) o `422 validation_error` (id desconocido o vacío). Sin `blob_key` (registro por ruta) no se exigen, pero el worker no puede entrenarlo. La idempotencia por `id` **no compara `replicas`** (las cambia la reparación).
- `POST /v1/jobs/{id}/commit`: `artifact.replicas` debe tener ≥3 ids distintos y conocidos → `422 insufficient_replicas`. El recuento lo repite `Apply` (determinista, `MinReplicas` estampado por el proponente); no existe modelo sin ellas.
- `GET /v1/models` y `GET /v1/models/{id}` exponen `artifact.replicas` (el registro vigente); `GET /v1/datasets[/{id}]` expone `replicas`. **Es la fuente que debe leer el `api`.**
- `claim`: `dataset` incluye `replicas` (aditivo).
- Comando interno sin ruta HTTP: `set_replicas{kind: "model"|"dataset", id, expect, replicas}` — compare-and-set sobre el conjunto exacto; igual al destino = éxito idempotente; `expect` desfasado → `409 replicas_conflict`. Lo propone el reparador del líder.

### 12.3 Códigos nuevos (completan §8)

| Código | HTTP | Cuándo |
|---|---|---|
| `insufficient_replicas` | 422 | Menos réplicas distintas que `min_replicas` |
| `replicas_conflict` | 409 | `set_replicas` con `expect` que ya no es el actual |
| `blob_corrupt` | 500 | El blob en disco no coincide con su checksum |
| `blob_too_large` | 413 | Supera `STORM_STORE_MAX_BLOB_MB` (512) |
| `source_unavailable` | 502 | `pull`: el origen no responde o no tiene el blob |
| `artifact_upload_failed` | (job) | Sin 3 confirmaciones en `STORM_STORE_UPLOAD_DEADLINE_MS` |

### 12.4 Algoritmo del cliente de réplicas (el `api` de Python lo reimplementa en el Bloque 5)

Fuente de verdad: `internal/blobclient/client.go`. **Orden de candidatos:** nodo propio primero; el resto por `sha256(key + "\x00" + node_id)` ascendente (bytes). **Escritura:** lanzar en paralelo los PUT que faltan sobre los primeros candidatos sin confirmar; un fallo pasa al siguiente; agotados, pausa `STORM_STORE_RETRY_MS` y reintento de los fallidos hasta `STORM_STORE_UPLOAD_DEADLINE_MS`; `409` es definitivo; el resultado lista solo las réplicas que confirmaron (`201`/`200`). **Lectura:** primero las réplicas registradas, luego el resto, siempre en ese orden; verificar el SHA-256 mientras se descarga y publicar con rename solo si coincide.

### 12.5 Qué cierra esta enmienda de §9

El punto 3 de §9 (forma de la escritura en 3 `store` y de la promoción/limpieza de huérfanos) queda resuelto: §12.1–§12.4 y `docs/STORE.md`. Sigue abierto el 2 (lectura de `meta` para inferencia; Bloque 5) y el 5 (consulta al profesor).

---

## 13. Enmiendas del Bloque 5 (23 dic 2026) — **mandan sobre §4 y §5.5 en lo que contradigan**

Verificadas contra `src/storm/infrastructure/cluster/*`, `src/storm/api/*` y el clúster real (`docs/EXPERIMENTOS_BLOQUE_5.md`). Diseño: `docs/API_REMOTA.md`.

### 13.1 API pública v1: extensiones aditivas

| Elemento | Definición |
|---|---|
| Cabecera `Idempotency-Key` en `POST /jobs` (opcional) | 1–200 caracteres tras `strip`; otro valor ⇒ `422 invalid_job_params`. `job_id = uuid5(5a7f2b0c-3d6e-4f1a-9b8c-0d1e2f3a4b5c, clave)`. Misma clave y mismo cuerpo ⇒ **el mismo job** (la respuesta repite `201` con el estado actual); misma clave y cuerpo distinto ⇒ `409 idempotency_key_conflict`. Sin cabecera: id aleatorio (v1) |
| Cabecera de respuesta `X-Storm-Stats-Missing` en `GET /inference/stats` | `node_id`s separados por comas, ordenados, de los `api` que no respondieron. Ausente si respondieron todos. El cuerpo conserva el formato v1 |
| `503 cluster_unavailable` | `meta` sin líder o sin quórum tras el plazo del cliente (5 s), o sin vista válida del puntero activo. `detail` incluye «resultado desconocido» si es una escritura que **puede** haberse aplicado |
| `503 dataset_upload_failed` | No se confirmaron 3 réplicas del fichero del dataset en el plazo (30 s). No se registra nada |
| `503 submission_failed` | `queue_full` de `meta` (el job **no** existe) o resultado desconocido (el job **puede** existir: se resuelve con `GET /jobs/{job_id}`). Siempre incluye `job_id` |

### 13.2 Canal `api` ↔ `api` (solo lectura)

`GET /internal/inference/samples` con `Authorization: Bearer <STORM_TOKEN_NODE>` → `200 {"node_id","samples":[[model_id,latency_ms,success],…]}` (solo filas locales). Token ausente o inválido ⇒
`401 unauthenticated`. Si el nodo no tiene `STORM_TOKEN_NODE` configurado el endpoint no existe (`404`). No figura en el OpenAPI v1. Pares: `STORM_API_PEERS` (`n1=n1:8000,…`), timeout 1 s por par, en paralelo.
**Límite:** los tres tokens comparten el entorno del contenedor: protegen contra llamantes externos, no entre procesos de un mismo nodo.

### 13.3 Cliente de `meta` del `api` (docs/API_REMOTA.md §2)

| Respuesta | Lectura | Escritura (id estable) |
|---|---|---|
| 2xx | devolver | devolver (`200` = ya existía) |
| `503 not_leader` / `node_unavailable`, error de red o timeout | siguiente endpoint | siguiente endpoint |
| `503 no_quorum` | siguiente ronda | **resultado desconocido**: se reintenta con el mismo id |
| `503 queue_full` | — | definitivo, el job no se creó |
| 4xx | definitivo | definitivo |
| otros 5xx | siguiente endpoint | siguiente endpoint (resultado posiblemente aplicado) |

Parámetros: intento `STORM_API_META_TIMEOUT_MS`=1000, plazo `STORM_API_META_DEADLINE_MS`=5000, pausa entre rondas 200 ms. Orden: nodo propio primero, resto por `node_id`.
Un `outcome_unknown` solo se declara en escrituras con un intento ambiguo (timeout, corte tras enviar, `no_quorum`, 5xx); un `ConnectionRefused` o un `not_leader` no aplican nada.

### 13.4 Cliente de réplicas del `api`

Idéntico a §12.4 (misma función `Order`; contraste en `testdata/order_vectors.json`). Además: la descarga se verifica contra el checksum **registrado en `meta`** y se guarda en una caché por contenido
`<cache>/<sha256><ext>`; un fichero sin verificar nunca llega a la caché. Plazo de una transferencia **por operación de socket**, acotado además por el plazo global.

### 13.5 Lectura del puntero «modelo activo» (cierra el punto 2 de §9)

Por `model_id`: vista con edad ≤ `STORM_API_ACTIVE_TTL_MS` (1000) ⇒ se usa sin consultar; si no, lectura ReadIndex de `GET /v1/models/{id}`. Si `meta` falla: se sirve la vista vieja si su edad ≤ `STORM_API_ACTIVE_STALE_MAX_MS` (30000) y el modelo pasa a **modo degradado**
(las peticiones no esperan a `meta`; un sondeo de fondo, uno por modelo, lo restablece); sin vista válida, `503 cluster_unavailable` inmediato. `deploy` actualiza la vista local. `TTL=0` ⇒ ReadIndex en cada petición.
Garantía: nunca se sirve un modelo que no haya sido activo; la obsolescencia está acotada por el TTL (normal) o por `stale_max` (sin quórum).

### 13.6 Variables de entorno del `api`

`STORM_API_BACKEND` (`cluster` | `fake`, este exige `STORM_ALLOW_FAKE_BACKEND=1`), `STORM_META_PEERS`, `STORM_STORE_PEERS`, `STORM_API_PEERS`, `STORM_TOKEN_CLIENT`, `STORM_TOKEN_NODE`, `STORM_NODE_ID`,
`STORM_API_DATASETS_SOURCE` (de dónde **lee** el `api` el fichero a registrar; **no** es `STORM_DATASETS_ROOT`, que es la caché del worker), `STORM_API_ARTIFACT_CACHE`, `STORM_API_META_TIMEOUT_MS`, `STORM_API_META_DEADLINE_MS`,
`STORM_API_ACTIVE_TTL_MS`, `STORM_API_ACTIVE_STALE_MAX_MS`, `STORM_API_STATS_PEER_TIMEOUT_MS`, `STORM_API_PRELOAD_ML` (1 por defecto en el clúster), y las de réplicas `STORM_STORE_RF`, `STORM_STORE_TRANSFER_TIMEOUT_MS`,
`STORM_STORE_UPLOAD_DEADLINE_MS`, `STORM_STORE_RETRY_MS`.

### 13.7 Qué cierra esta enmienda de §9

El punto 2 de §9 (lectura de `meta` para inferencia) queda resuelto: §13.5. Sigue abierto el 5 (consulta al profesor).

---

## 14. Enmiendas del Bloque 7 (27 dic 2026): **mandan sobre §7 y §11**

- Si el runner muere por una señal que no envió el agente, este **no** envía `fail`: deja de listar el intento en `running`, su lease vence y `meta` asigna `attempt+1`. Si `claim` reentrega el intento abandonado, el agente lo ignora. No cambian rutas ni mensajes.
- Un runner que sale con código de error o con salida inválida sigue siendo `runner_crashed`, terminal.
- El scheduler libera el hueco del intento perdido antes de reasignarlo.
