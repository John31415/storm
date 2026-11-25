# STORM — Arquitectura, capacidades y límites de Ray (Fase 1)

Fecha de redacción: 2026-11-25. Ray 2.52.0, Python 3.11.

Este documento recoge **solo** lo observado y decidido durante el desarrollo de la Fase 1. Cada afirmación lleva una etiqueta para poder defenderla:

- **[Requisito]**: impuesto por el profesor.
- **[Decisión]**: decisión arquitectónica acordada.
- **[Recomendación]**: recomendación técnica adoptada, sin ser un requisito.
- **[Observado]**: visto en una ejecución real (salida de tests, `curl`, logs).
- **[Probado por tests]**: cubierto por tests automáticos, no observado en el clúster Docker.
- **[Hipótesis]**: creída pero no verificada.

---

## 1. Alcance y estado de la Fase 1

**[Requisito]** La Fase 1 es un prototipo sobre Ray. No se implementan mecanismos propios de coordinación, scheduling ni tolerancia a fallos. La tolerancia a dos fallos simultáneos (nivel 2) **no está implementada ni se pretende demostrar en esta fase**.

**[Requisito]** Docker Compose está prohibido: todos los contenedores se gestionan con `docker run`.

**[Requisito]** Una sola máquina; los "nodos" son contenedores.

Objetivos funcionales cubiertos (los 12 tienen endpoint): registro de datasets, jobs concurrentes, distribución entre workers, estado y métricas de entrenamiento, artefactos y versiones, despliegue, inferencia, métricas de inferencia y consulta de workers.

Datasets y algoritmos probados de extremo a extremo en el clúster Docker:

| Dataset | Tamaño | Algoritmo | Resultado observado |
|---|---|---|---|
| Auto MPG | 18 KB | `linear_regression` | R² 0.790; 6 filas descartadas (`horsepower = '?'`) |
| Spotify Tracks | 20 MB | `kmeans` | silhouette 0.181 (muestra de 10 000); 5 clusters |
| AG News (train) | 33 MB | `tfidf_logreg` | accuracy 0.919 |
| Digit Recognizer (train) | 74 MB | `mlp` | accuracy 0.970 (llegó a `max_iter=50` sin converger) |

**[Observado]** Las métricas del clúster coinciden exactamente con las medidas en el host, lo que indica resultados reproducibles entre ambos entornos.

Pruebas automáticas al cierre de este documento: 216 unitarios, 5 de integración (Ray local) y 1 e2e (Ray local, API completa). **[Observado]** No existe todavía un test e2e automático contra el clúster Docker; esa validación se hizo manualmente con `curl`.

---

## 2. Arquitectura

### 2.1 Capas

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
│ infrastructure/  (implementaciones sustituibles)
│   RayExecutor    task_registry, training_tasks│
│   SQLite*Repository   FilesystemArtifactStore │
│ serving/  JoblibModelLoader                   │
│ ml/       linear_regression, tfidf_logreg,    │
│           kmeans, mlp (ML puro, sin E/S)      │
└───────────────────────────────────────────────┘
```

Interfaces definidas en `application/interfaces/`: `Executor`, `DatasetRepository`, `JobRepository`, `ModelRepository`, `InferenceLogRepository`, `ArtifactStore`, `ModelLoader`.

**[Decisión]** Raíz de composición única: `create_app(settings, executor=None)` es el único sitio que conoce las implementaciones concretas. Los tests inyectan un `FakeExecutor` y una BD en memoria.

### 2.2 Despliegue en Docker

**[Observado]** Red `storm-net`, imagen única `storm:0.3`, cuatro contenedores:

| Contenedor | Función | Recursos / notas |
|---|---|---|
| `storm-head` | Head de Ray | `--num-cpus=0`: solo coordina, no ejecuta tareas |
| `storm-worker-1` | Worker | 2 CPU, 3 GB |
| `storm-worker-2` | Worker | 2 CPU, 3 GB, `--shm-size=1g` |
| `storm-api` | FastAPI (uvicorn) | Se conecta con Ray Client (`ray://storm-head:10001`); publica el puerto 8000 |

Volúmenes (bind mounts del host):

- `datasets/`: solo lectura en todos los contenedores.
- `artifacts/`: lectura/escritura en los workers; solo lectura en `storm-api`.
- `data/` (SQLite): solo en `storm-api`. **[Decisión]** Los workers nunca acceden a la base de datos.

Variables de entorno de rutas (`STORM_DATASETS_ROOT`, `STORM_ARTIFACTS_ROOT`): cada contenedor monta los directorios donde quiere, por eso la base de datos y los modelos guardan **rutas relativas / claves**, no rutas absolutas. **[Decisión]**

Matices del despliegue actual:

- **[Observado]** El código se monta como volumen (`-v src:/app/src` con `PYTHONPATH=/app/src`) para no reconstruir la imagen en cada cambio (el build tardó cerca de 2000 s). La copia de `src/` dentro de la imagen queda tapada por el volumen. **[Hipótesis]** La imagen sola, sin volumen, funciona igual: solo se comprobó que importa el paquete y carga el registro de tareas.
- **[Observado]** Solo `storm-worker-2` lleva `--shm-size=1g`. El head y `storm-worker-1` usan los 64 MB por defecto y Ray avisa de que el object store cae a `/tmp`. Los jobs terminaron igualmente.

### 2.3 Contrato HTTP

| Método | Endpoint | Notas |
|---|---|---|
| POST | `/datasets` | Registra por **ruta relativa** a la raíz de datasets; formato y tamaño se obtienen del archivo |
| GET | `/datasets`, `/datasets/{id}` | |
| POST | `/jobs` | `dataset_id`, `algorithm`, `target` (según algoritmo), `params` opcional |
| GET | `/jobs`, `/jobs/{id}` | Sincroniza el estado al consultar |
| GET | `/workers` | Filtro `?status=ALIVE\|DEAD` |
| GET | `/models` | Filtro `?name=` |
| GET | `/models/{id}` | |
| POST | `/models/{id}/deploy` | Activa esa versión (sirve también como rollback) |
| POST | `/inference/{model_id}` | Solo sobre el modelo activo |
| GET | `/inference/stats` | Global y por modelo: total, errores, media, p95 |

**[Decisión]** Formato de error único: `{"error": "<código>", "detail": "<texto>"}`.

| Situación | HTTP | Código |
|---|---|---|
| Dataset, job o modelo inexistente | 404 | `dataset_not_found`, `job_not_found`, `model_not_found` |
| Archivo de dataset inexistente | 404 | `dataset_file_not_found` |
| Nombre de dataset duplicado | 409 | `dataset_already_exists` |
| Modelo no activo | 409 | `model_not_deployed` |
| Ruta inválida, formato no soportado, algoritmo no disponible, parámetros inválidos, features inválidas, validación de esquema | 422 | `invalid_dataset_path`, `unsupported_dataset_format`, `algorithm_not_available`, `invalid_job_params`, `invalid_features`, `validation_error` |
| Fallo al enviar el job al executor | 503 | `submission_failed` |
| Artefacto ausente o corrupto | 503 | `model_artifact_unavailable` |
| Fallo de predicción | 500 | `inference_failed` |

**[Decisión]** No se exponen detalles internos en el contrato: `execution_id` (del executor) y `artifact_path` (del almacén) no aparecen en las respuestas. Así el contrato sobrevive a la sustitución de Ray y del `ArtifactStore`.

### 2.4 Dominio y ciclo de vida de un job

**[Decisión]** Estados: `PENDING → RUNNING → SUCCEEDED | FAILED`, más `PENDING → FAILED` cuando el executor rechaza el envío. Sin `CANCELLED`. Las transiciones inválidas lanzan `InvalidJobTransition` en el dominio, no en la API.

Reglas que se introdujeron pensando en la Fase 2 **[Recomendación]**:

1. **Compare-and-set**: `JobRepository.update_if_status(job, expected)` es una única sentencia `UPDATE ... WHERE id=? AND status=?`; si otro componente ya cambió el estado, devuelve `False`.
2. **IDs generados por el dominio (UUID)**, no por la BD.
3. **El job se persiste antes de enviarse** a ejecución.
4. **Entidades inmutables**: cada transición devuelve una copia.
5. `ModelRepository.create` asigna la versión (`max+1` por nombre) y activa la nueva de forma atómica; un índice único parcial garantiza un solo modelo activo por nombre; `job_id` único evita dos modelos del mismo job.

**[Probado por tests]** Estas garantías (incluido que un segundo escritor con vista desactualizada pierde el compare-and-set). **[Hipótesis]** No se ha probado una carrera real entre hilos: la garantía descansa en la atomicidad de las sentencias SQL.

### 2.5 Flujo de un entrenamiento

1. `POST /jobs`: valida dataset y algoritmo, guarda el `Job` en `PENDING`, llama a `executor.submit(algoritmo, payload)` y guarda el `execution_id`.
2. El worker resuelve el nombre de tarea en el registro, carga el dataset desde su volumen, entrena, guarda el artefacto (`models/{job_id}/model.joblib`) y devuelve solo metadatos (clave y métricas).
3. Al consultar el job (`GET /jobs[/{id}]`), el servicio pregunta al executor; si terminó, crea el `Model` (idempotente por `job_id`) y marca el job `SUCCEEDED` con compare-and-set.

**[Decisión]** La base de datos es la fuente de verdad del estado; Ray solo ejecuta. **[Decisión]** `algorithm` es un identificador de lista cerrada, nunca código arbitrario; el contrato de `Executor` es `submit(task_name, payload_json) -> execution_id` más `get_status`, `get_result` y `list_workers`, todos no bloqueantes.

### 2.6 Despliegue e inferencia

**[Decisión]** "Desplegar" = activar una versión. Cada entrenamiento activa automáticamente su modelo; `deploy` permite volver a otra versión. `storm-api` carga el artefacto en una caché en memoria (también bajo demanda tras un reinicio). Antes de activar se carga el artefacto: si falla, el activo no cambia **[Probado por tests]**.

**[Observado]** Inferencia verificada en el clúster para los cuatro algoritmos. Texto (AG News) recibe `{"text": "..."}`; los modelos tabulares reciben cada feature por nombre (Digits: 784 features, un JSON voluminoso).

**[Decisión]** Cada petición a un modelo existente y activo se registra en `inference_logs` (éxito o error, latencia). Las de modelos inexistentes (404) o no activos (409) no se registran. Un fallo al escribir el log no tumba la inferencia.

**[Observado]** Los logs de inferencia sobreviven al reinicio de `storm-api`.

---

## 3. Qué hace Ray y qué hace STORM

| Responsabilidad | Quién |
|---|---|
| Ejecutar tareas en workers, scheduling | Ray |
| Pertenencia de nodos y su estado | Ray (STORM lo traduce a `WorkerInfo`) |
| Estado e historial de jobs | **STORM** (SQLite) |
| Persistencia y versionado de modelos | **STORM** |
| Almacenamiento de artefactos | **STORM** (`ArtifactStore` sobre filesystem compartido) |
| Consistencia de transiciones de estado | **STORM** (compare-and-set) |
| Detectar ejecuciones perdidas | **STORM** (parcial; ver §5) |
| Reintentos | Nadie: `max_retries=0` (ver §4.3) |

**[Decisión]** No se asume que Ray recupere jobs, estados ni artefactos tras la caída del head.

---

## 4. Capacidades y limitaciones de Ray observadas

### 4.1 Capacidades

- **[Observado]** Distribución entre workers: 8 jobs de `linear_regression` repartidos como `storm-worker-1: 6`, `storm-worker-2: 2`. Una prueba manual anterior con 8 tareas `ping` ya había mostrado ejecución en ambos workers.
- **[Observado]** Ray Client (`ray://storm-head:10001`) soporta lo que usa `RayExecutor`: `ray.remote`, `ray.wait(timeout=0)`, `ray.get` y `ray.nodes()`.
- **[Observado]** Ray acepta nombres de host en `--node-ip-address` y los workers resuelven `storm-head:6379` en `storm-net`.
- **[Observado]** Con Ray local, los procesos worker heredan las variables de entorno del driver.
- **[Observado]** Tras `docker start storm-head`, `ray status` mostró de nuevo 3 nodos y 4 CPU sin reiniciar los workers. Fue una sola observación; no se afirma que sea una garantía de Ray.
- **[Observado]** Sin límites de memoria problemáticos: ningún job (el MLP sobre Digits, 74 MB, incluido) murió por falta de memoria con `--memory=3g`. No se midió el consumo real.

### 4.2 Limitaciones

- **Reparto desigual.** **[Observado]** 6/2 con tareas cortas. **[Hipótesis]** Ray llena primero el nodo con recursos libres y los jobs terminan antes de que use el otro; con tareas largas el reparto debería ser más parejo. Sin comprobar.
- **Nodos fantasma.** **[Observado]** Cada reinicio de un worker deja una entrada `Alive: False` en `ray.nodes()` (2, luego 4, luego 6 entradas muertas en `GET /workers`). **[Observado]** `ray status` llegó a contar 5 nodos activos con 4 CPU mientras `ray.nodes()` marcaba 2 como muertos; la discrepancia no está explicada. STORM los muestra como `DEAD` en lugar de filtrarlos.
- **Conexión desde un contenedor que no es nodo.** **[Observado]** `ray.init(address="storm-head:6379")` desde `storm-api` no terminó de arrancar (Ray buscó un `node_ip_address.json` de sesión local). Funcionó con Ray Client (`ray://storm-head:10001`). **[Hipótesis]** Ray Client está en modo mantenimiento y tiene limitaciones; no se ha comprobado contra la documentación.
- **Caída del head.** **[Observado]** `storm-head` apareció detenido (`Exited (255)`) en dos ocasiones; la causa no se identificó, y sus logs no muestran error. Con el head caído, `storm-api` no arrancó: su lifespan se bloquea en `executor.connect()`, expira y la aplicación sale con código 3. No hay reintentos de conexión, así que la API depende del orden de arranque.
- **Reintentos.** **[Decisión]** `max_retries=0`. **[Hipótesis]** Si Ray reintentara una tarea cuyo worker ya guardó el artefacto, el reintento fallaría con `ArtifactAlreadyExists`. No se probó; se evitó por diseño. Con `max_retries=0` un worker que muere deja el job en `FAILED`.
- **Registro de tareas.** **[Observado]** Un worker puede ejecutar `_run_task` sin haber importado los módulos de tareas (`UnknownTask` en el e2e). Se corrigió cargando las tareas de forma diferida en `get_task`. No debe depender del orden de imports de cada proceso.

---

## 5. Deudas y límites conocidos de la Fase 1

**Estado de los jobs**

- **Sincronización perezosa.** **[Decisión]** El estado solo avanza cuando alguien consulta `GET /jobs`. **[Hipótesis]** Es suficiente para la demostración.
- **Marcas de tiempo.** **[Observado]** `started_at` y `finished_at` reflejan el instante de la consulta, no la ejecución real (diferían en microsegundos, tres minutos después de crear el job). No sirven para medir duración en la Fase 3; hay que registrar tiempos reales desde el worker.
- **`worker` dentro de `metrics`.** **[Decisión provisional]** Se hizo para demostrar el reparto sin tocar dominio ni BD. El diseño correcto es un campo propio en `Job`. El hostname también queda en las métricas del `Model`.
- **Pérdida de ejecución.** **[Decisión]** El mapeo `execution_id → ObjectRef` vive en memoria de `storm-api`. **[Probado por tests]** Si el executor no reconoce un `execution_id`, el job pasa a `FAILED` ("ejecución perdida"). **[Hipótesis]** No se provocó en Docker una caída de la API con jobs en vuelo. Además, si `submit` tiene éxito pero la API muere antes de guardar el `execution_id`, el job queda `PENDING` sin ejecución indefinidamente.

**Puntos únicos de fallo** (relevantes para el nivel 2 de la Fase 2)

- **[Requisito]** Un filesystem compartido caído invalida el nivel 2. Aquí afecta a **datasets y artefactos**, no solo a los artefactos.
- SQLite es un único archivo gestionado por una sola instancia de `storm-api`.
- La caché de modelos y el registro de ejecuciones están en memoria de un único proceso.
- El head de Ray es un coordinador único.

**Otras limitaciones**

- Estadísticas de inferencia: leen todos los logs en cada consulta; no escalan a millones de filas.
- Los artefactos los crea el worker como `root` con permisos `0600`; desde el host sin privilegios puede no poderse leerlos ni borrarlos. `storm-api` los lee sin problema porque también corre como root.
- `joblib.load` ejecuta código al deserializar. Es aceptable solo porque los artefactos los produce nuestro propio worker en un directorio controlado.
- Un fallo al escribir el log de inferencia se pierde sin aviso (solo queda en el log del proceso).
- Registro de datasets **por ruta**, no por subida HTTP. **[Hipótesis]** El profesor lo acepta; **pendiente de confirmar**. Si exige subida, solo se añade un endpoint que guarde el archivo y llame al mismo servicio.
- Versionado: se conservan los artefactos históricos y se mueve un puntero `active`. La respuesta del profesor ("cada versión reemplaza a la anterior") es ambigua; esta es una **interpretación provisional** pendiente de aclarar. No se borra nada automáticamente.
- Preprocesado simple: en Auto MPG, `origin` y `model year` entran como numéricas; MLP sobre Digits para en `max_iter=50` sin converger.
- Sin test automático del reintento de `ModelRepository.create` ante colisión de versión, de `ExecutionNotFinished`, ni de `os.link` bajo escrituras concurrentes.
- Aviso de deprecación de Starlette sobre `httpx` en los tests; sin efecto actual.
- Si el entorno tiene una VPN activa, el puerto 8000 publicado puede rechazar o resetear conexiones. **[Observado]** Con la VPN apagada funcionó; que la VPN fuera la causa es **[Hipótesis]** plausible, no confirmada.

---

## 6. Puntos de sustitución para la Fase 2

La sustitución de Ray no debe tocar `domain/` ni los servicios de `application/`. Está confinada a:

| Componente | Interfaz | Qué habrá que resolver en la Fase 2 |
|---|---|---|
| Ejecución | `Executor` (+ registro de tareas) | Sustituir `RayExecutor`: scheduling, detección de fallos de workers y reintentos idempotentes. El contrato (`submit` por nombre, estado y resultado no bloqueantes, `list_workers`) no asume Ray |
| Estado de jobs | `JobRepository` | Sustituir SQLite por almacenamiento replicado y consistente; el compare-and-set debe mantenerse |
| Modelos | `ModelRepository` | Reproducir el índice parcial "un activo por nombre" y la asignación atómica de versión |
| Datasets / artefactos | `ArtifactStore` y `datasets_root` | Sustituir el filesystem compartido (SPOF); `os.link` es específico del filesystem local |
| Serving | `ModelLoader`, `DeploymentService` | Serving replicable en lugar de una única caché en un proceso |
| Observación de workers | `Executor.list_workers`, `WorkerInfo` | Fuente propia de pertenencia y estado en lugar de `ray.nodes()` |

Lo que **no** se resolvió y condicionará el diseño de la Fase 2: sin SPOF, ningún estado importante solo en memoria, recuperación ante la pérdida simultánea de dos componentes cualesquiera (procesos o nodos completos), y reconciliación de jobs cuyo estado quedó incierto. Que un componente tenga dos réplicas no basta para cumplirlo; habrá que analizar dominios de fallo, dependencias y garantías de consistencia.

---

## 7. Pendientes de la Fase 1

- Confirmar con el profesor: registro de datasets por ruta y significado de "cada versión reemplaza a la anterior".
- Congelar el contrato externo (revisión de endpoints, errores y campos).
- Decidir si se resuelven las deudas de §5 antes de cerrar la fase (campo propio `worker`, tiempos reales de ejecución, reintentos de conexión de la API).
- Un test o script de demostración reproducible contra el clúster Docker.