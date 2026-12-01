# STORM — Fase 1: arquitectura, contrato y dependencias de Ray

| | |
|---|---|
| **Proyecto** | Plataforma distribuida de entrenamiento y serving de ML |
| **Sistema** | STORM (Scalable Training, Orchestration, Replication and Machine Learning Model Deployment) |
| **Versiones** | Ray 2.52.0, Python 3.11 |

## Mapa de la documentación

| Documento | Contenido |
|---|---|
| `docs/FASE1.md` (este) | Qué es STORM, cómo está construido, el contrato, qué hace Ray y qué hace STORM, mapa de dependencias, hallazgos, deudas y puerta de salida |
| `docs/GUIA_DOCKER_FASE_1.md` | Cómo levantar, operar y parar el sistema |
| `docs/EXPERIMENTOS_FASE_1.md` | Qué experimentos se hicieron, cómo ejecutarlos y el registro de sus resultados |
| `docs/DATASETS.md` | Cómo descargar los datasets |


---

## 1. Problema y servicio

Entrenar un modelo suele verse como un programa que lee un dataset y escribe un modelo. STORM aborda el problema de sistemas que hay detrás: muchos experimentos concurrentes, workers que aparecen y desaparecen, artefactos que deben sobrevivir a fallos, estado de trabajos que debe seguir siendo coherente y modelos que luego hay que servir. El algoritmo de aprendizaje no es la parte difícil.

| Cliente | Operaciones | Resultado observable que promete el sistema |
|---|---|---|
| Quien entrena | Registrar un dataset, enviar un job de entrenamiento, consultar su estado y métricas | El job se acepta de inmediato (`PENDING`) y termina en `SUCCEEDED` con un modelo versionado, o en `FAILED` con una causa. Nunca queda un modelo sin artefacto |
| Quien sirve | Listar modelos, desplegar (activar) una versión, pedir inferencia | Solo el modelo activo responde; cambiar de versión es atómico y un rollback es otro `deploy` |
| Operador | Listar workers, consultar estadísticas de inferencia | Se ve qué workers conoce el sistema y cuántas inferencias, errores y qué latencia (media y p95) hubo |

El requisito del enunciado que más condiciona el diseño: **el fallo de un worker no debe perder silenciosamente un artefacto ya reconocido ni dejar el registro de trabajos permanentemente inconsistente.** §7 recoge qué se observó al respecto, incluido un caso en que el sistema no lo cumple.

---

## 2. Alcance y estado de la Fase 1

- La Fase 1 es un prototipo sobre Ray. No se implementan mecanismos propios de coordinación, scheduling ni tolerancia a fallos. La tolerancia a dos fallos simultáneos (nivel 2) **no está implementada ni se pretende demostrar en esta fase**.
- Una sola máquina; los "nodos" son contenedores.

**Funcionalidad cubierta** (todas con endpoint): registro de datasets, jobs concurrentes, distribución entre workers, estado y métricas de entrenamiento, artefactos y versiones, despliegue, inferencia, métricas de inferencia y consulta de workers.

**Algoritmos y datasets probados de extremo a extremo en el clúster Docker**

| Dataset | Tamaño | Algoritmo | Resultado observado |
|---|---|---|---|
| Auto MPG | 18 KB | `linear_regression` | R² 0,790; 6 filas descartadas (`horsepower = '?'`) |
| Spotify Tracks | 20 MB | `kmeans` | silhouette 0,181 (muestra de 10 000); 5 clusters |
| AG News (train) | 33 MB | `tfidf_logreg` | accuracy 0,919 |
| Digit Recognizer (train) | 74 MB | `mlp` | accuracy 0,95; 100 épocas |

El MLP es una implementación propia en numpy, sin scikit-learn, con una partición de validación tomada del conjunto de entrenamiento. Las métricas medidas en el clúster coinciden exactamente con las del host: los resultados son reproducibles entre ambos entornos.

**Tests.** 284 en total: 278 unitarios, 5 de integración (Ray local) y 1 e2e (Ray local, API completa), todos en verde. No hay un test automático contra el clúster Docker; esa validación la cubren los experimentos de `docs/EXPERIMENTOS_FASE_1.md`.

---

## 3. Arquitectura

### 3.1 Componentes de la aplicación y del runtime Ray

```mermaid
flowchart LR
    C["Cliente HTTP<br/>curl o React"]

    subgraph API["contenedor storm-api"]
        direction TB
        R["api/ FastAPI"]
        S["application/ servicios<br/>Job, Dataset, Model, Deployment,<br/>Inference, Stats, Worker"]
        X["RayExecutor<br/>implementa Executor"]
        DB[("SQLite<br/>data/storm.db")]
        MC["Caché de modelos<br/>en memoria"]
        MAP["Mapa execution_id a ObjectRef<br/>en memoria"]
        R --> S
        S --> X
        S --> DB
        S --> MC
        X --> MAP
    end

    subgraph HEAD["contenedor storm-head: nodo Ray head, 0 CPU"]
        direction TB
        CP["Ray Client proxy :10001"]
        DR["Ray Client server<br/>driver Ray, uno por sesión de API"]
        GCS["GCS :6379<br/>membresía, tareas, recursos"]
        DASH["Dashboard y State API :8265"]
        CP --> DR
        DR --> GCS
    end

    subgraph W1["contenedor storm-worker-1: 2 CPU, 3 GB"]
        direction TB
        RL1["raylet"] --> T1["proceso worker Ray<br/>ejecuta _run_task"]
    end

    subgraph W2["contenedor storm-worker-2: 2 CPU, 3 GB"]
        direction TB
        RL2["raylet"] --> T2["proceso worker Ray<br/>ejecuta _run_task"]
    end

    FS[("Bind mounts del host<br/>datasets/ solo lectura<br/>artifacts/")]

    C -->|"HTTP :8000"| R
    X -->|"ray://storm-head:10001"| CP
    X -.->|"list_tasks: QUEUED o RUNNING"| DASH
    GCS --> RL1
    GCS --> RL2
    T1 -->|"lee dataset, escribe artefacto"| FS
    T2 -->|"lee dataset, escribe artefacto"| FS
    MC -->|"carga artefacto, solo lectura"| FS
```

El *driver* de Ray no vive en `storm-api`. Con Ray Client, cada sesión de la API arranca en el head un proceso `ray.util.client.server ... --mode=specific-server`, que figura en `ray list jobs` como un job `DRIVER`. Esto determina qué ocurre con las tareas cuando la API cae (§7, H1).

### 3.2 Quién posee qué

| Contenedor | Componente de aplicación | Componente de Ray | Estado que posee |
|---|---|---|---|
| `storm-api` | FastAPI, servicios, `RayExecutor`, caché de modelos, repositorios | Cliente (Ray Client) | SQLite (datasets, jobs, modelos, logs de inferencia); mapa `execution_id → ObjectRef` y caché de modelos, ambos **solo en memoria** |
| `storm-head` | Ninguno | GCS, scheduler, proxy y driver de Ray Client, dashboard | Estado del clúster: nodos, recursos, tareas. No ejecuta tareas (`--num-cpus=0`) y no toca la BD |
| `storm-worker-1/2` | Tareas de entrenamiento (`task_registry`, `training_tasks`, `ml/`) | raylet y procesos worker | Ninguno persistente. Lee el dataset y escribe el artefacto; devuelve solo metadatos (clave del artefacto, métricas, hostname). Nunca accede a la BD |
| Volúmenes del host | — | — | `datasets/` (solo lectura en todos), `artifacts/models/{job_id}/model.joblib` (escritura en workers, lectura en la API), `data/storm.db` (solo la API) |

**[Decisión]** Los workers nunca acceden a la base de datos. La BD y los modelos guardan **rutas relativas o claves**, no rutas absolutas: cada contenedor monta los directorios donde quiere, y las variables `STORM_DATASETS_ROOT` y `STORM_ARTIFACTS_ROOT` indican dónde están.

### 3.3 Capas del código

**[Decisión]** Backend modular (no microservicios). La lógica de negocio no depende directamente de Ray, SQLite ni del filesystem.

```
              Clientes (React, curl)
                       │  HTTP
                       ▼
┌───────────────────────────────────────────────┐
│ api/          FastAPI, esquemas, errores      │
├───────────────────────────────────────────────┤
│ application/  Servicios + interfaces          │
│   DatasetService  JobService  ModelService    │
│   DeploymentService  InferenceService         │
│   InferenceStatsService  WorkerService        │
├───────────────────────────────────────────────┤
│ domain/       Job, Dataset, Model,            │
│               InferenceLog, WorkerInfo        │
├───────────────────────────────────────────────┤
│infrastructure/ (implementaciones sustituibles)│
│   RayExecutor    task_registry, training_tasks│
│   SQLite*Repository   FilesystemArtifactStore │
│ serving/  JoblibModelLoader                   │
│ ml/       linear_regression, tfidf_logreg,    │
│           kmeans, mlp (ML puro, sin E/S)      │
└───────────────────────────────────────────────┘
```

Interfaces en `application/interfaces/`: `Executor`, `DatasetRepository`, `JobRepository`, `ModelRepository`, `InferenceLogRepository`, `ArtifactStore`, `ModelLoader`.

Raíz de composición única: `create_app(settings, executor=None)` es el único sitio que conoce las implementaciones concretas. Los tests inyectan un `FakeExecutor` y una BD en memoria.

El contrato de `Executor` no asume Ray: `submit(task_name, payload) -> execution_id`, más `get_status`, `get_result` y `list_workers`, todos no bloqueantes. `algorithm` es un identificador de lista cerrada, nunca código arbitrario.

### 3.4 Flujo de un entrenamiento

```mermaid
sequenceDiagram
    participant C as Cliente
    participant A as storm-api
    participant DB as SQLite
    participant D as Driver Ray en el head
    participant G as GCS y raylets
    participant W as Worker Ray
    participant FS as datasets y artifacts

    C->>A: POST /jobs
    A->>DB: guarda el job en PENDING
    A->>D: _run_task.remote con nombre y payload
    D->>G: encola la tarea, 1 CPU
    A->>DB: guarda execution_id si sigue PENDING
    A-->>C: 201 PENDING
    G->>W: asigna la tarea a un nodo con CPU libre
    W->>FS: lee el dataset en solo lectura
    W->>W: entrena
    W->>FS: escribe artifacts/models/job_id/model.joblib
    W-->>D: resultado con clave y métricas
    C->>A: GET /jobs/id
    A->>D: ray.wait con timeout 0 y list_tasks
    A->>D: ray.get del resultado
    A->>DB: crea el modelo y marca SUCCEEDED con compare-and-set
    A-->>C: 200 SUCCEEDED
```

1. `POST /jobs` valida dataset y algoritmo, guarda el `Job` en `PENDING`, llama a `executor.submit(...)` y guarda el `execution_id`.
2. El worker resuelve el nombre de la tarea en el registro, carga el dataset, entrena, guarda el artefacto y devuelve solo metadatos.
3. Al consultar el job, el servicio pregunta al executor; si terminó, crea el `Model` (idempotente por `job_id`) y marca el job `SUCCEEDED` con compare-and-set.

La BD es la fuente de verdad del estado; Ray solo ejecuta. El estado solo avanza cuando alguien consulta `GET /jobs` (sincronización perezosa): no hay ningún proceso en segundo plano que lo haga. `RUNNING` solo se afirma con evidencia (Ray ya asignó un nodo, consultado con la State API del dashboard), porque `PENDING → RUNNING` no se puede deshacer en el dominio.

### 3.5 Despliegue e inferencia

"Desplegar" es activar una versión. Cada entrenamiento activa automáticamente su modelo; `deploy` permite volver a otra versión. `storm-api` carga el artefacto en una caché en memoria, también bajo demanda tras un reinicio. Antes de activar se carga el artefacto: si falla, el activo no cambia. 

Inferencia verificada en el clúster para los cuatro algoritmos. Los modelos de texto reciben `{"features": {"text": "..."}}`; los tabulares reciben cada feature por nombre (Digits: 784 features).

Cada petición a un modelo existente y activo se registra en `inference_logs` (éxito o error, latencia). Las de modelos inexistentes (404) o no activos (409) no se registran. Un fallo al escribir el log no tumba la inferencia.

---

## 4. Contrato de comportamiento y API

### 4.1 Operaciones

| Operación | Ruta | Resultado observable |
|---|---|---|
| Registrar dataset | `POST /datasets` (`name`, `path`) | 201. Se registra por **ruta relativa** a la raíz de datasets (aprobado por el profesor); formato y tamaño salen del archivo |
| Consultar datasets | `GET /datasets`, `GET /datasets/{id}` | 200 con `id, name, path, format, size_bytes, created_at` |
| Enviar trabajo | `POST /jobs` (`dataset_id`, `algorithm`, `target` según algoritmo, `params` opcional) | 201 con `status: PENDING`. El job ya está persistido |
| Consultar trabajo | `GET /jobs`, `GET /jobs/{id}` | 200 con `id, dataset_id, algorithm, params, status, created_at, started_at, finished_at, error, metrics, model_id`. **Sincroniza** el estado al consultar |
| Listar workers | `GET /workers?status=ALIVE\|DEAD` | 200 con `hostname, status, cpus_total` |
| Listar modelos | `GET /models?name=`, `GET /models/{id}` | 200 con `id, name, version, algorithm, job_id, metrics, created_at, is_active`. Cada entrenamiento exitoso crea la versión siguiente y la activa. Se conservan todas las versiones y un puntero marca la activa (interpretación confirmada con el profesor) |
| Desplegar | `POST /models/{id}/deploy` | 200. Activa esa versión; sobre una anterior es un rollback |
| Inferencia | `POST /inference/{model_id}` (`features`) | 200 con `model_id, prediction`. Solo sobre el modelo activo |
| Estadísticas | `GET /inference/stats` | 200. Global y por modelo: total, errores, latencia media y p95 |

Algoritmos (lista cerrada): `linear_regression`, `tfidf_logreg`, `kmeans`, `mlp`.

### 4.2 Ciclo de vida de un job

```mermaid
stateDiagram-v2
    [*] --> PENDING: POST /jobs persiste antes de enviar
    PENDING --> RUNNING: una consulta ve que Ray asignó nodo
    PENDING --> FAILED: envío rechazado o fallo visto en la primera consulta
    RUNNING --> SUCCEEDED: resultado disponible y modelo creado
    RUNNING --> FAILED: fallo de ejecución o ejecución perdida
    SUCCEEDED --> [*]
    FAILED --> [*]
```

No existe `CANCELLED`. Las transiciones inválidas lanzan `InvalidJobTransition` en el dominio, no en la API.

### 4.3 Errores

Formato único: `{"error": "<código>", "detail": "<texto>"}`.

| Situación | HTTP | Código |
|---|---|---|
| Dataset, job o modelo inexistente | 404 | `dataset_not_found`, `job_not_found`, `model_not_found` |
| Archivo de dataset inexistente | 404 | `dataset_file_not_found` |
| Nombre de dataset duplicado | 409 | `dataset_already_exists` |
| Modelo no activo | 409 | `model_not_deployed` |
| Ruta, formato, algoritmo, parámetros o features inválidos; validación de esquema | 422 | `invalid_dataset_path`, `unsupported_dataset_format`, `algorithm_not_available`, `invalid_job_params`, `invalid_features`, `validation_error` |
| El executor no acepta el job | 503 | `submission_failed` (incluye el `job_id`) |
| Artefacto ausente o corrupto | 503 | `model_artifact_unavailable` |
| Fallo de predicción | 500 | `inference_failed` |

### 4.4 Reglas del dominio que sostienen el contrato

1. **Compare-and-set.** `JobRepository.update_if_status(job, expected)` es una única sentencia `UPDATE ... WHERE id=? AND status=?`; si otro componente ya cambió el estado, devuelve `False` y gana el estado de la BD.
2. **IDs generados por el dominio (UUID)**, no por la BD.
3. **El job se persiste antes de enviarse** a ejecución.
4. **Entidades inmutables:** cada transición devuelve una copia.
5. **Modelos.** `ModelRepository.create` asigna la versión (`max+1` por nombre) y activa la nueva de forma atómica; un índice único parcial garantiza un solo modelo activo por nombre; `job_id` único evita dos modelos del mismo job.
6. **Artefactos.** El worker los guarda con escritura atómica y sin sobrescribir (`ArtifactAlreadyExists`).

**[Probado por tests]** Todas estas reglas, incluido que un segundo escritor con vista desactualizada pierde el compare-and-set. **[Hipótesis]** No se ha probado una carrera real entre hilos: la garantía descansa en la atomicidad de las sentencias SQL.

### 4.5 Garantías del contrato v1

1. **El job se persiste antes de enviarse.** Si el envío falla, queda `FAILED` y el cliente recibe 503. 
2. **Los estados terminales son definitivos**, y solo existen las transiciones de §4.2. 
3. **Un modelo por job y un solo modelo activo por nombre.** 
4. **Un modelo reconocido tiene su artefacto:** el worker escribe el artefacto antes de devolver el resultado, y el modelo solo se crea después. 
5. **`deploy` valida que el artefacto carga antes de activar.** 

### 4.6 Lo que el contrato v1 no garantiza

- **Que el estado del job sea actual.** Cambia solo al consultar. Un job cuyo worker o API murió figura como `PENDING` o `RUNNING` en la BD hasta la siguiente consulta.
- **Que `started_at` y `finished_at` sean tiempos reales.** Son el instante de la sincronización.
- **Reintentos.** No existen (`max_retries=0`): un job cuyo worker muere queda `FAILED` y el cliente debe reenviarlo.
- **Supervivencia de trabajo en vuelo** a la caída de la API o del worker.
- **Que un trabajo terminado llegue a convertirse en modelo** si la API se reinicia antes de que alguien consulte su estado (§7, H2). Es el hueco más importante frente al requisito de §1.
- **Que el texto de `error` sea estable.** Es texto libre y puede incluir el mensaje literal de Ray (ids de nodo, comandos de diagnóstico). Es una fuga de un detalle interno: los clientes no deben analizarlo.
- **Que `GET /workers` esté actualizado.** Informa la vista de Ray, que va con retraso respecto a la realidad, y conserva todos los nodos muertos históricos.
- **Un hueco adicional:** si `submit` tiene éxito pero la API muere antes de guardar el `execution_id`, el job queda `PENDING` sin ejecución indefinidamente. **[Hipótesis]** No se ha provocado.

### 4.7 Cambios previstos que no rompen el contrato

En la Fase 2 está justificado mejorar, sin cambiar rutas ni semántica externa: tiempos reales de inicio y fin, un campo propio `worker` en el job (hoy provisional dentro de `metrics`), códigos de error normalizados en lugar de texto de Ray, y la declaración completa de respuestas en OpenAPI. Cualquier otro cambio debe justificarse por escrito.

---

## 5. Qué hace Ray y qué hace STORM

| Responsabilidad | Quién |
|---|---|
| Ejecutar tareas en workers, colas y scheduling | Ray |
| Aislamiento de procesos y transporte entre API y clúster | Ray (Ray Client) |
| Pertenencia de nodos y su estado | Ray (STORM lo traduce a `WorkerInfo`) |
| Propagar el fallo de una tarea | Ray (`NODE_DIED`, `WORKER_DIED`) |
| Estado e historial de jobs | **STORM** (SQLite) |
| Persistencia y versionado de modelos | **STORM** |
| Almacenamiento de artefactos | **STORM** (`ArtifactStore` sobre filesystem compartido) |
| Consistencia de transiciones de estado | **STORM** (compare-and-set) |
| Detectar ejecuciones perdidas | **STORM**, de forma parcial (§4.6, §7) |
| Reintentos | Nadie: `max_retries=0` |

### 5.1 Capacidades de Ray observadas

- Distribución del trabajo entre los workers y ejecución concurrente limitada por los CPU lógicos (1 por tarea).
- Ray Client (`ray://storm-head:10001`) soporta lo que usa `RayExecutor`: `ray.remote`, `ray.wait(timeout=0)`, `ray.get` y `ray.nodes()`. La State API del dashboard permite distinguir una tarea en cola de una en ejecución.
- Ray acepta nombres de host en `--node-ip-address` y los workers resuelven `storm-head:6379` en `storm-net`.
- Con Ray local, los procesos worker heredan las variables de entorno del driver.
- Un worker reiniciado se reincorpora al clúster y acepta trabajo sin intervención en la API ni en el head.
- Ninguna tarea murió por falta de memoria con `--memory=3g`. No se midió el consumo real.

### 5.2 Limitaciones de Ray observadas

- **Reparto no uniforme.** Con poca carga Ray tiende a concentrar las tareas en un worker; con el clúster saturado reparte. Es la política de scheduling por defecto de Ray, que prefiere empaquetar mientras el nodo tiene recursos libres; no se ha contrastado con la documentación.
- **La vista de membresía va con retraso.** Un nodo caído sigue figurando vivo, y sus recursos siguen contabilizados, durante decenas de segundos.
- **Nodos fantasma.** Cada reinicio de un worker deja una entrada `DEAD` en `ray.nodes()`, y Ray no las elimina. `ray status` lista como "Active" también los nodos muertos, aunque el total de recursos sí es correcto; la causa no está explicada. STORM los muestra como `DEAD` en lugar de filtrarlos.
- **Conexión desde un contenedor que no es nodo.** `ray.init(address="storm-head:6379")` desde `storm-api` no termina de arrancar (Ray busca un `node_ip_address.json` de sesión local). Funciona con Ray Client. Ray Client está en modo mantenimiento y tiene limitaciones; no se ha comprobado contra la documentación.
- **Dependencia del orden de arranque.** Con el head caído, `storm-api` no arranca: su `lifespan` se bloquea en `executor.connect()`, expira y la aplicación sale con código 3. No hay reintentos de conexión. `storm-head` apareció detenido (`Exited (255)`) en dos ocasiones sin causa identificada y sin errores en sus logs.
- **Reintentos.** `max_retries=0`. Si Ray reintentara una tarea cuyo worker ya guardó el artefacto, el reintento fallaría con `ArtifactAlreadyExists`. No se probó; se evitó por diseño.
- **Registro de tareas.** Un worker puede ejecutar `_run_task` sin haber importado los módulos de tareas (`UnknownTask` en el e2e). Se corrigió cargando las tareas de forma diferida en `get_task`: no debe depender del orden de imports de cada proceso.

---

## 6. Mapa de dependencias del middleware

| Requisito | Mecanismo en Fase 1 | Evidencia | Pregunta para el rediseño nativo |
|---|---|---|---|
| Ejecución remota | `@ray.remote(max_retries=0) _run_task(nombre, payload)`; el nombre se resuelve en un registro de lista cerrada | E0, E3 | ¿Qué protocolo explícito de worker hace falta: transporte, formato de mensaje, identidad de worker? |
| Worker con estado | No se usan actors. El estado vive en SQLite (API) y en el filesystem compartido | §3.2 | ¿Qué proceso posee el estado de cada job y modelo, y cómo se replica y se recupera? |
| Scheduling | Scheduler de Ray con recursos lógicos (1 CPU por tarea, 4 CPU en total) | E0, E3 | ¿Hace falta scheduling dinámico o basta una política simple? ¿Quién decide el worker? |
| Resultado remoto | `ObjectRef` en un mapa en memoria de `storm-api`; solo viajan metadatos | E2b | ¿Basta job ID más un almacén de resultados durable? ¿Quién notifica que un trabajo terminó? |
| Membresía | GCS de Ray; `ray.nodes()` traducido a `WorkerInfo` | E1 | ¿Bootstrap estático, registro, gossip, DHT o coordinador? ¿Cómo se retiran los muertos? |
| Detección de fallos | Ray notifica la tarea fallida (`NODE_DIED`, `WORKER_DIED`) y mantiene su propio detector de nodos por comprobaciones de salud | E1 | ¿Qué señal de sospecha se usa, qué timeouts o leases, y qué acción habilita cada una? |
| Reintento | Ninguno (`max_retries=0`) | E1, E2 | ¿Cuál es la semántica real? Reintentar exige idempotencia: el guardado no sobrescribe |
| Propiedad y vida de las tareas | Cada tarea pertenece al *driver* (job Ray) de la sesión de API; si el driver termina, Ray mata sus tareas | E2, E2c | Si cae el coordinador, ¿el trabajo en curso debe sobrevivir? ¿Quién lo posee y con qué lease? |
| Recursos | Recursos lógicos de Ray; la memoria la limita Docker (3 GB por worker) | E3 | ¿Qué restricciones importan (CPU, memoria)? ¿Qué evita trabajo sin límite (backpressure)? |
| Observabilidad | State API del dashboard (`list_tasks`) para `QUEUED` frente a `RUNNING`; `ray status` y `ray list` | E3 | ¿Qué evidencia debe exponer la versión nativa: logs estructurados, ids estables, métricas? |
| Conexión y descubrimiento del cliente | Ray Client `ray://storm-head:10001`; la API no arranca si el head no responde | §5.2 | ¿Cómo encuentra un proceso al sistema? ¿Reintentos de conexión? |
| Almacenamiento de datasets y artefactos | **No es Ray:** bind mounts de un único host | §3.2 | ¿Qué se replica, dónde y cuándo puede una escritura declararse durable? |

---

## 7. Hallazgos de la fase

Cada hallazgo remite al experimento que lo reproduce; las cifras y la evidencia están en `docs/EXPERIMENTOS_FASE_1.md`.

| # | Hallazgo | Experimento | Consecuencia para el rediseño |
|---|---|---|---|
| H1 | **La vida de una tarea está atada al driver que la envió.** Si la API se reinicia con un job en ejecución, Ray mata el worker que lo ejecuta (`WORKER_DIED`, "its job has finished") | E2 | El coordinador debe persistir la cola y los jobs, y decidir explícitamente si el trabajo en curso sobrevive |
| H2 | **Un trabajo terminado y no consultado se pierde al reiniciar la API.** El worker escribe el artefacto, pero el mapa en memoria desaparece y el job se declara "ejecución perdida" sin modelo. **[Observado]** En la BD de desarrollo hay 10 jobs `mlp` en ese estado: sus artefactos se escribieron unas 18 horas antes de que el job se marcara `FAILED`, en la primera consulta posterior al reinicio | E2b | El worker debe notificar la finalización a un almacén durable en vez de depender de una referencia volátil, y hace falta reconciliar artefactos sin modelo |
| H3 | El fallo de una **tarea** llega casi al instante cuando el nodo cierra sus conexiones, pero la **membresía** del nodo tarda decenas de segundos en reflejarlo | E1 | El detector de fallos propio debe distinguir señales y justificar timeouts; no basta un único listado de nodos |
| H4 | El estado del job solo avanza al consultar, y `started_at` y `finished_at` no son tiempos reales | E1, E2 | Mover la transición de estado a un monitor o a eventos del worker, y registrar tiempos reales en el worker |
| H5 | El texto de error de Ray se cuela en el campo `error` | E1 | Códigos de error propios y normalizados |
| H6 | Con poca carga Ray concentra el trabajo en un worker; con el clúster saturado reparte | E0, E3 | Política de scheduling explícita y justificada |
| H7 | Cuatro tareas concurrentes tardan más cada una que una sola | E0, E3 | Línea base para la comparación Ray/nativo de la Fase 3 |
| H8 | Los nodos muertos se acumulan, y `ray status` los cuenta como activos | E1 | Membresía propia que retire a los muertos y no mezcle historial con estado actual |
| H9 | Un crash del worker durante el entrenamiento no deja artefacto parcial ni modelo huérfano | E1 | El orden "persistir antes, crear modelo al terminar" resiste este fallo; falta probar un fallo durante el guardado |
| H10 | Un worker reiniciado se reincorpora y acepta trabajo sin intervención | E1 | Requisito de la versión nativa: re-registro automático de un worker al volver |

> **Estado:** H1 a H10 proceden de la campaña piloto y de la BD de desarrollo. Se confirman, o se corrigen, con las ejecuciones definitivas de `docs/EXPERIMENTOS_FASE_1.md`.

### 7.1 Lo que no se cubre en la Fase 1

Fallo del head (se observó dos veces `Exited (255)` sin causa), partición de red, pérdida de paquetes, solicitud duplicada, fallo durante el guardado del artefacto y carga muy por encima de la capacidad. Quedan para la campaña de la Fase 3 sobre la versión nativa. `docs/EXPERIMENTOS_FASE_1.md` indica cuáles de estos casos sí entran en E1 a E3.

---

## 8. Deudas y límites conocidos

**Estado de los jobs**

- **Sincronización perezosa.** El estado solo avanza al consultar (H4). Suficiente para la demostración, y no suficiente para una plataforma real.
- **Marcas de tiempo.** `started_at` y `finished_at` reflejan el instante de la consulta, no la ejecución. No sirven para medir duración en la Fase 3: hay que registrar tiempos reales desde el worker.
- **`worker` dentro de `metrics`.** **[Decisión provisional]** Se hizo para demostrar el reparto sin tocar dominio ni BD. El diseño correcto es un campo propio en `Job`. El hostname también queda en las métricas del `Model`.
- **Pérdida de ejecución.** El mapeo `execution_id → ObjectRef` vive en memoria de `storm-api`. Si el executor no reconoce un `execution_id`, el job pasa a `FAILED` ("ejecución perdida"). **[Probado por tests]** Y **[Observado]** en H1 y H2.

**Puntos únicos de fallo** (relevantes para el nivel 2 de la Fase 2)

- Un filesystem compartido caído invalida el nivel 2. Aquí afecta a **datasets y artefactos**, no solo a los artefactos. **[Requisito]**
- SQLite es un único archivo gestionado por una sola instancia de `storm-api`.
- La caché de modelos y el registro de ejecuciones están en memoria de un único proceso.
- El head de Ray es un coordinador único.

**Otras limitaciones**

- Las estadísticas de inferencia leen todos los logs en cada consulta; no escalan a millones de filas.
- Los artefactos los crea el worker como `root` con permisos `0600`; desde el host sin privilegios puede no poderse borrarlos. `storm-api` los lee porque también corre como root.
- `joblib.load` ejecuta código al deserializar. Es aceptable solo porque los artefactos los produce nuestro propio worker en un directorio controlado.
- Un fallo al escribir el log de inferencia se pierde sin aviso (solo queda en el log del proceso).
- Registro de datasets por ruta, no por subida HTTP (aprobado por el profesor).
- Preprocesado simple: en Auto MPG, `origin` y `model year` entran como numéricas.
- Sin test automático del reintento de `ModelRepository.create` ante colisión de versión, de `ExecutionNotFinished`, ni de `os.link` bajo escrituras concurrentes.
- La API no tiene autenticación; la seguridad de la Fase 1 se reduce a la lista cerrada de algoritmos y a la validación de rutas relativas.

---

## 9. Puntos de sustitución para la Fase 2

La sustitución de Ray no debe tocar `domain/` ni los servicios de `application/`. Está confinada a:

| Componente | Interfaz | Qué habrá que resolver en la Fase 2 |
|---|---|---|
| Ejecución | `Executor` (+ registro de tareas) | Sustituir `RayExecutor`: scheduling, detección de fallos de workers y reintentos idempotentes. El contrato no asume Ray |
| Estado de jobs | `JobRepository` | Sustituir SQLite por almacenamiento replicado y consistente; el compare-and-set debe mantenerse |
| Modelos | `ModelRepository` | Reproducir el índice parcial "un activo por nombre" y la asignación atómica de versión |
| Datasets y artefactos | `ArtifactStore` y `datasets_root` | Sustituir el filesystem compartido (SPOF); `os.link` es específico del filesystem local |
| Serving | `ModelLoader`, `DeploymentService` | Serving replicable en lugar de una única caché en un proceso |
| Observación de workers | `Executor.list_workers`, `WorkerInfo` | Fuente propia de pertenencia y estado en lugar de `ray.nodes()` |

Lo que **no** se resolvió y condicionará el diseño: sin SPOF, ningún estado importante solo en memoria, recuperación ante la pérdida simultánea de dos componentes cualesquiera (procesos o nodos completos), y reconciliación de jobs y artefactos cuyo estado quedó incierto (H2). Que un componente tenga dos réplicas no basta: habrá que analizar dominios de fallo, dependencias y garantías de consistencia.

---

## 10. Puerta de salida de la Fase 1

**1. ¿Qué problema resuelve la aplicación?** Permite registrar datasets, entrenar modelos supervisados sencillos en varios workers concurrentes, versionarlos como artefactos durables, activar una versión y servir inferencia, exponiendo el estado de jobs y workers, las métricas de entrenamiento y las estadísticas de inferencia.

**2. ¿Qué comportamiento externo debe sobrevivir al rediseño?** El contrato de §4: las rutas y respuestas, el ciclo de vida del job (`PENDING → RUNNING → SUCCEEDED | FAILED`), el versionado con un solo modelo activo por nombre y rollback con `deploy`, la inferencia solo sobre el modelo activo, el formato de errores, y la garantía de que un modelo reconocido tiene su artefacto.

**3. ¿Qué comportamiento viene de mi código?** Persistencia y consistencia del estado de jobs, modelos, datasets y logs (SQLite, compare-and-set, índices únicos), versionado y activación, validación y formato de errores, almacenamiento atómico y sin sobrescritura de artefactos, selección de tareas por nombre en lista cerrada, serving y estadísticas, y la traducción de la vista de Ray a `WorkerInfo`.

**4. ¿Qué comportamiento viene de Ray?** Scheduling y colas; ejecución remota y aislamiento de procesos; el transporte entre API y clúster (Ray Client); la propagación de fallos de tarea; la membresía de nodos y su retraso; la contabilidad de recursos; la vida de las tareas atada al driver; y la observabilidad (State API, `ray status`).

**5. ¿Qué semántica de fallo observé en vez de asumir?**
- Si el worker muere durante un entrenamiento, el job queda `FAILED` casi al instante, sin artefacto ni modelo (H9), aunque la membresía tarda mucho más en reflejarlo (H3).
- Si la API se reinicia con un job en ejecución, el trabajo muere con ella; no se orfana (H1).
- Si la API se reinicia con un job ya terminado y sin consultar, el trabajo se pierde pero el artefacto queda huérfano (H2). Esto contradijo mi suposición inicial.
- Un worker reiniciado se reincorpora solo (H10).
- Con saturación, Ray encola y ejecuta por oleadas con una penalización por job (H7).

Lo asumido y no observado está en §7.1. Con esto se congela el contrato v1.

---

## 11. Experimentos

El detalle, los comandos y los resultados están en `docs/EXPERIMENTOS_FASE_1.md`. Los experimentos prueban el comportamiento de Ray antes de retirarlo:

| ID | Escenario (vocabulario del curso) | Pregunta |
|---|---|---|
| E0 | F0, línea base | ¿Cuánto tarda un job aislado? |
| E3 | Workload concurrente con saturación | ¿Cómo encola y reparte Ray 8 jobs en 4 CPU? |
| E2 | F2 sobre `storm-api` con un job en ejecución | ¿Sobrevive un job en vuelo al reinicio de la API? |
| E2b | F8 sobre `storm-api`: efecto exitoso con respuesta perdida | ¿Qué pasa si la API se reinicia con el job ya terminado y sin consultar? |
| E2c | F1 sobre `storm-api` (cierre brusco) con un job en ejecución | ¿Cambia el resultado de E2 sin cierre ordenado? |
| E1 | F1 sobre un worker, con recuperación | ¿Qué ve el cliente cuando muere el worker? ¿Y la membresía? |

---

## 12. Declaración de uso de IA

```yaml
ai_use:
  used: true
  tools:
    - Claude Sonnet 5.5 (asistente conversacional, sin modo agente)
  activities:
    - debugging
    - test generation
    - experiment design
    - documentation drafting
  verification:
    - unit, integration and e2e tests (284)
    - manual runs on the Docker cluster with evidence kept in experiments/
    - fault experiments with predictions written before execution
    - manual review of generated code and documents
```
