# STORM — Guía de despliegue con Docker (Fase 1)

## 1. Visión general del sistema

### 1.1 Diagrama de nodos

```
                          HOST (laptop Linux, Docker Engine)
 ┌──────────────────────────────────────────────────────────────────────────┐
 │                                                                          │
 │   Cliente (curl / React)                                                 │
 │        │  HTTP :8000                                                     │
 │        ▼                                                                 │
 │  ┌──────────────┐    red Docker "storm-net" (172.18.0.0/16)              │
 │  │  storm-api   │                                                        │
 │  │  FastAPI     │── Ray Client  ray://storm-head:10001 ──┐               │
 │  │              │                                        ▼               │
 │  │  SQLite      │                              ┌──────────────────┐      │
 │  │ caché modelos│                              │   storm-head     │      │
 │  │logs inference│                              │   Ray head       │      │
 │  └──────┬───────┘                              │   0 CPU          │      │
 │         │ lee (ro)                             │   GCS :6379      │      │
 │         │                                      │   dashboard :8265│      │
 │         │                                      └────────┬─────────┘      │
 │         │                                  asigna tareas│                │
 │         │                         ┌─────────────────────┴───────┐        │
 │         │                         ▼                             ▼        │
 │         │                ┌────────────────┐           ┌────────────────┐ │
 │         │                │ storm-worker-1 │           │ storm-worker-2 │ │
 │         │                │ Ray worker     │           │ Ray worker     │ │
 │         │                │ 2 CPU, 3 GB    │           │ 2 CPU, 3 GB    │ │
 │         │                └───┬────────┬───┘           └───┬────────┬───┘ │
 │         │          lee (ro)  │        │ escribe (rw)      │        │     │
 │         │                    ▼        ▼                   ▼        ▼     │
 │  ┌──────┴──────────────────────────────────────────────────────────────┐ │
 │  │ Bind mounts del host:                                               │ │
 │  │   ./datasets  (solo lectura en todos)                               │ │
 │  │   ./artifacts (rw en workers, ro en la API)                         │ │
 │  │   ./data      (SQLite; SOLO la API)                                 │ │
 │  │   ./src       (código, ro; ver §3.3)                                │ │
 │  └─────────────────────────────────────────────────────────────────────┘ │
 └──────────────────────────────────────────────────────────────────────────┘
```

### 1.2 Quién maneja qué información y qué tareas tiene

| Nodo | Información que maneja | Tareas |
|---|---|---|
| **storm-api** | Metadatos en SQLite: datasets, jobs (estado), modelos (versiones, activo), logs de inferencia. Caché en memoria de modelos cargados. Mapa `execution_id → ObjectRef` (en memoria). Lee `artifacts/` y `datasets/` (solo lectura) | Recibir y validar peticiones; crear jobs y persistirlos **antes** de enviarlos; consultar el estado a Ray y sincronizarlo con la BD (compare-and-set); crear el `Model` al terminar un job; desplegar/activar versiones; servir inferencia y registrar métricas; listar workers |
| **storm-head** | Estado del clúster Ray: nodos, recursos, cola de tareas. **No** ejecuta tareas (`--num-cpus=0`) y no toca la BD | Coordinar el clúster, asignar tareas a workers, atender a la API por Ray Client, exponer el dashboard |
| **storm-worker-1/2** | Lee el dataset (solo lectura) y escribe el artefacto del modelo en `artifacts/`. Devuelve solo **metadatos** (clave del artefacto, métricas, hostname). Nunca accede a la BD | Ejecutar la tarea de entrenamiento (`linear_regression`, `tfidf_logreg`, `kmeans`, `mlp`): cargar datos, entrenar, serializar con joblib, guardar el artefacto de forma atómica y sin sobrescribir |
| **Volúmenes del host** | `datasets/`: datos de entrada. `artifacts/models/{job_id}/model.joblib`: modelos. `data/storm.db`: SQLite | Almacenamiento compartido entre contenedores (de un solo host) |

Puertos: **8000** (API, publicado), **8265** (dashboard de Ray, publicado desde el head), **6379** (GCS de Ray) y **10001** (Ray Client), ambos solo dentro de `storm-net`.

### 1.3 Flujo de un entrenamiento

```mermaid
sequenceDiagram
    participant C as Cliente
    participant A as storm-api
    participant DB as SQLite (data/)
    participant H as storm-head
    participant W as worker-1/2
    participant FS as datasets/ y artifacts/

    C->>A: POST /jobs
    A->>DB: guarda Job (PENDING)
    A->>H: submit(task_name, payload)
    H->>W: asigna tarea
    A->>DB: guarda execution_id
    A-->>C: 201 (PENDING)
    W->>FS: lee dataset (ro)
    W->>W: entrena
    W->>FS: guarda artifacts/models/{job_id}/model.joblib
    C->>A: GET /jobs/{id}
    A->>H: get_status / get_result
    H-->>A: metadatos (clave, métricas)
    A->>DB: crea Model (versión+activo) y marca Job SUCCEEDED
    A-->>C: 200 (SUCCEEDED)
    C->>A: POST /inference/{model_id}
    A->>FS: carga artefacto (ro, 1ª vez)
    A->>DB: registra log de inferencia
    A-->>C: predicción
```

Detalle importante: **el estado del job solo avanza cuando alguien lo consulta** (sincronización perezosa). Por eso en la demo hay que consultar `GET /jobs/{id}` hasta ver `SUCCEEDED`.

---

## 2. Requisitos previos

```bash
docker --version          # Docker Engine, usable sin sudo
ls datasets/              # ag-news, auto-mpg, digit-recognizer, spotify-tracks
```

Desde la raíz del repositorio (`storm/`).

---

## 3. Montaje paso a paso (desde cero)

### 3.1 Limpiar restos anteriores (opcional, solo si ya existen)

Borra solo contenedores del proyecto; no toca imágenes, datos ni modelos.

```bash
docker rm -f storm-api storm-worker-1 storm-worker-2 storm-head 2>/dev/null
docker ps -a --filter name=storm-
```

### 3.2 Construir la imagen

Una sola imagen (`storm:0.3`) para los cuatro contenedores; solo cambia el comando de arranque. Contiene Python 3.11 y las dependencias de producción (Ray 2.52.0, FastAPI, uvicorn, scikit-learn, pandas, joblib). No lleva dependencias de desarrollo (pytest, httpx).

```bash
docker build -t storm:0.3 .
```


```bash
docker images storm
docker run --rm storm:0.3 python -c "import storm, ray; print(ray.__version__)"
docker run --rm storm:0.3 python -c "from storm.infrastructure.execution.task_registry import get_task; print(get_task('linear_regression'))"
```

Esperado: `2.52.0` y la función `linear_regression_task`.

**[Recomendación]** Si hubiera que reconstruir, ordena el `Dockerfile` para copiar `pyproject.toml` y `uv.lock`, instalar dependencias y copiar `src/` después: así un cambio de código no reinstala todo.

### 3.3 Directorios del host y red

```bash
mkdir -p artifacts data
docker network create storm-net        # si ya existe, avisará y puedes seguir
docker network ls | grep storm-net
```

- `artifacts/` y `data/` están en `.gitignore`; `datasets/` también.
- Código por volumen: los comandos montan `./src` en `/app/src` (solo lectura) con `PYTHONPATH=/app/src`, de modo que los cambios de código se aplican con un `docker restart`, sin reconstruir. **[Hipótesis]** La imagen sola, sin ese volumen, funciona igual; solo se probó que importa el paquete y el registro de tareas.

### 3.4 Arrancar el head de Ray

El head va **primero**. `--num-cpus=0` hace que solo coordine.

```bash
docker run -d --name storm-head --network storm-net --hostname storm-head \
  -p 8265:8265 \
  -v "$(pwd)/datasets:/data/datasets:ro" \
  -v "$(pwd)/artifacts:/data/artifacts" \
  -e STORM_DATASETS_ROOT=/data/datasets \
  -e STORM_ARTIFACTS_ROOT=/data/artifacts \
  -e PYTHONPATH=/app/src \
  -v "$(pwd)/src:/app/src:ro" \
  storm:0.3 \
  ray start --head --node-ip-address=storm-head --port=6379 \
  --dashboard-host=0.0.0.0 --num-cpus=0 --block
```

Verificación (espera ~20 s):

```bash
docker logs storm-head 2>&1 | tail -5
docker exec storm-head ray status
```

Esperado: 1 nodo activo, sin fallos. Ray aceptó el nombre de host como `--node-ip-address`. El dashboard queda en `http://localhost:8265`.

### 3.5 Arrancar los workers

Cada worker: 2 CPU y 3 GB. `--shm-size=1g` evita el aviso de `/dev/shm` (64 MB por defecto) que degrada el object store de Ray.

```bash
docker run -d --name storm-worker-1 --network storm-net --hostname storm-worker-1 \
  --cpus=2 --memory=3g --shm-size=1g \
  -v "$(pwd)/datasets:/data/datasets:ro" \
  -v "$(pwd)/artifacts:/data/artifacts" \
  -e STORM_DATASETS_ROOT=/data/datasets \
  -e STORM_ARTIFACTS_ROOT=/data/artifacts \
  -e PYTHONPATH=/app/src \
  -v "$(pwd)/src:/app/src:ro" \
  storm:0.3 \
  ray start --address=storm-head:6379 --node-ip-address=storm-worker-1 --num-cpus=2 --block
```

```bash
docker run -d --name storm-worker-2 --network storm-net --hostname storm-worker-2 \
  --cpus=2 --memory=3g --shm-size=1g \
  -v "$(pwd)/datasets:/data/datasets:ro" \
  -v "$(pwd)/artifacts:/data/artifacts" \
  -e STORM_DATASETS_ROOT=/data/datasets \
  -e STORM_ARTIFACTS_ROOT=/data/artifacts \
  -e PYTHONPATH=/app/src \
  -v "$(pwd)/src:/app/src:ro" \
  storm:0.3 \
  ray start --address=storm-head:6379 --node-ip-address=storm-worker-2 --num-cpus=2 --block
```

Nota: durante el desarrollo solo `storm-worker-2` llevó `--shm-size=1g`; `storm-worker-1` y el head usaron el valor por defecto y los jobs terminaron igualmente. Poner `1g` en ambos workers es una **[Recomendación]**.

Verificación (espera ~30 s; un worker puede tardar en aparecer):

```bash
sleep 30
docker exec storm-head ray status
```

Esperado: **3 nodos activos y `0.0/4.0 CPU`**. El head aporta 0 CPU; los 4 son de los workers.

### 3.6 Arrancar la API

La API se conecta al head con **Ray Client** (`ray://storm-head:10001`). Conectarse con `storm-head:6379` desde un contenedor que no es nodo de Ray no terminó de arrancar.

```bash
docker run -d --name storm-api --network storm-net --hostname storm-api \
  -p 8000:8000 \
  -v "$(pwd)/datasets:/data/datasets:ro" \
  -v "$(pwd)/artifacts:/data/artifacts:ro" \
  -v "$(pwd)/data:/data/db" \
  -e STORM_DATASETS_ROOT=/data/datasets \
  -e STORM_ARTIFACTS_ROOT=/data/artifacts \
  -e STORM_DATABASE_URL=sqlite:////data/db/storm.db \
  -e STORM_RAY_ADDRESS=ray://storm-head:10001 \
  -e PYTHONPATH=/app/src \
  -v "$(pwd)/src:/app/src:ro" \
  storm:0.3
```

- La URL de SQLite lleva **4 barras** (`sqlite:////`): ruta absoluta.
- `artifacts/` va en solo lectura: la API solo carga modelos, no los escribe.
- `data/` solo se monta aquí: los workers no tocan la BD.
- La API **debe arrancar después del head**: si no puede conectar, su arranque expira y el contenedor sale con código 3. No hay reintentos.

```bash
sleep 20
docker logs storm-api 2>&1 | tail -5
curl -i http://127.0.0.1:8000/workers
```

Esperado: `Application startup complete` y `200` con la lista de workers (2 `ALIVE`; más entradas `DEAD` si hubo reinicios). El head **no** aparece en esa lista.

---

## 4. Recorrido de demostración

Todos los comandos desde el host. Los ids se extraen con `python3` para no copiarlos a mano.

### 4.1 Registrar un dataset y entrenar

```bash
DS=$(curl -s -X POST http://127.0.0.1:8000/datasets -H 'content-type: application/json' \
  -d '{"name":"auto-mpg","path":"auto-mpg/auto-mpg.csv"}' | python3 -c "import sys,json; print(json.load(sys.stdin)['id'])")
echo $DS

JOB=$(curl -s -X POST http://127.0.0.1:8000/jobs -H 'content-type: application/json' \
  -d "{\"dataset_id\":\"$DS\",\"algorithm\":\"linear_regression\",\"target\":\"mpg\"}" | python3 -c "import sys,json; print(json.load(sys.stdin)['id'])")
echo $JOB
```

Sigue el estado (pasa por `RUNNING` y termina en `SUCCEEDED`):

```bash
for i in 1 2 3 4 5 6; do
  curl -s http://127.0.0.1:8000/jobs/$JOB | python3 -c "import sys,json; j=json.load(sys.stdin); print(j['status'], (j.get('metrics') or {}).get('r2'), (j.get('metrics') or {}).get('worker'))"
  sleep 5
done
```

Esperado: `SUCCEEDED`, R² ≈ 0.79 y el worker que lo ejecutó. El artefacto aparece en `artifacts/models/<job>/model.joblib`.

### 4.2 Los cuatro algoritmos

| Dataset (`path` relativa) | `algorithm` | `target` | Referencia observada |
|---|---|---|---|
| `auto-mpg/auto-mpg.csv` | `linear_regression` | `mpg` | R² 0.790 |
| `ag-news/ag-news-train.jsonl` | `tfidf_logreg` | `label` | accuracy 0.919; ~20-30 s |
| `spotify-tracks/spotify-tracks.csv` | `kmeans` | **no se envía** (se rechaza con 422) | silhouette 0.181 |
| `digit-recognizer/digit-recognizer-train.csv` | `mlp` | `label` | accuracy 0.970; ~75-90 s |

Los tiempos del clúster son estimaciones basadas en el intervalo de consulta, porque `started_at`/`finished_at` reflejan el momento de la consulta, no de la ejecución.

### 4.3 Concurrencia y reparto entre workers

```bash
for i in $(seq 1 8); do
  curl -s -X POST http://127.0.0.1:8000/jobs -H 'content-type: application/json' \
    -d "{\"dataset_id\":\"$DS\",\"algorithm\":\"linear_regression\",\"target\":\"mpg\"}" > /dev/null
done
sleep 30
curl -s http://127.0.0.1:8000/jobs | python3 -c "
import sys,json,collections
c=collections.Counter(j['metrics']['worker'] for j in json.load(sys.stdin) if j['metrics'] and 'worker' in j['metrics'])
print(c)"
```

Esperado: ambos workers ejecutan tareas. La vez que se midió, el reparto fue 6 y 2; no está garantizado que sea equitativo con tareas cortas. El listado `GET /jobs` también sincroniza los jobs.

### 4.4 Modelos, despliegue, inferencia y métricas

```bash
curl -s "http://127.0.0.1:8000/models?name=auto-mpg-linear_regression" | python3 -c "import sys,json; print([(m['version'], m['is_active']) for m in json.load(sys.stdin)])"

M=$(curl -s "http://127.0.0.1:8000/models?name=auto-mpg-linear_regression" | python3 -c "import sys,json; print(json.load(sys.stdin)[0]['id'])")
curl -s -X POST http://127.0.0.1:8000/models/$M/deploy | cut -c1-120; echo

curl -s -X POST http://127.0.0.1:8000/inference/$M -H 'content-type: application/json' \
  -d '{"features":{"cylinders":4,"displacement":120,"horsepower":90,"weight":2500,"acceleration":15,"model year":78,"origin":1}}'
echo
curl -s http://127.0.0.1:8000/inference/stats
```

- La primera versión del modelo es la 1; cada entrenamiento crea la siguiente y la activa. `deploy` sobre una versión anterior es un **rollback**. Solo el modelo activo sirve inferencia (409 si no).
- Modelo de texto (AG News): `{"features":{"text":"..."}}`. Modelo de Digits: 784 features `pixel0`…`pixel783`.
- La primera inferencia tras un reinicio es más lenta (carga el artefacto): 172 ms.

---

## 5. Operación diaria

### 5.1 Orden de arranque y parada

Arranque: **head → workers → API**. Parada: API → workers → head.

```bash
docker stop storm-api storm-worker-1 storm-worker-2 storm-head
docker start storm-head && sleep 20
docker start storm-worker-1 storm-worker-2 && sleep 30
docker start storm-api && sleep 20
docker exec storm-head ray status
```

**[Observado]** Tras `docker start storm-head`, los workers que seguían corriendo reaparecieron solos (3 nodos, 4 CPU). Fue una sola observación; no se afirma como garantía de Ray.

### 5.2 Aplicar un cambio de código

El código va por volumen: basta reiniciar los contenedores para que los procesos de Ray lo recarguen. No hace falta reconstruir.

```bash
docker restart storm-worker-1 storm-worker-2 storm-api
sleep 30
curl -s http://127.0.0.1:8000/workers
```

Efecto secundario: cada reinicio de un worker deja una entrada `DEAD` más en `GET /workers`. Ray conserva los nodos muertos; no se eliminan.

### 5.3 Datos persistentes y reinicio completo

- La BD (`data/storm.db`) y los modelos (`artifacts/`) sobreviven a los reinicios de contenedores.
- **Operación destructiva, solo si quieres empezar de cero:** borrar `data/storm.db` pierde datasets, jobs, modelos y logs registrados; borrar `artifacts/models/` pierde los modelos. Los artefactos los crea `root` con permisos `0600`, así que desde el host puede hacer falta `sudo`, o borrarlos desde un contenedor:

```bash
docker run --rm -v "$(pwd)/artifacts:/a" storm:0.3 sh -c 'rm -rf /a/models'
rm -f data/storm.db     # solo con la API detenida
```

No borres uno sin el otro: la BD referenciaría artefactos inexistentes (la inferencia daría 503 `model_artifact_unavailable`).

---

## 6. Problemas encontrados y cómo se resolvieron

| Síntoma | Causa | Qué hacer |
|---|---|---|
| `ray status` muestra 1 nodo justo después de arrancar un worker | El worker aún se registra | Esperar 20-30 s y repetir |
| La API no arranca; log `ray client connection timeout`, `Application startup failed`, salida con código 3 | `storm-head` no estaba corriendo (apareció `Exited (255)` dos veces; causa sin identificar) | `docker start storm-head`, esperar, y `docker start storm-api` |
| `curl` al puerto 8000 devuelve `Connection reset` aunque la API responde desde dentro del contenedor | Probable interferencia de la VPN en el host | Apagar la VPN **[Hipótesis]** plausible; no confirmada |
| `ray.init("storm-head:6379")` desde la API se queda buscando `node_ip_address.json` | La API no es nodo de Ray | Usar `ray://storm-head:10001` |
| Job `FAILED` con `UnknownTask` | Un worker ejecutó la tarea sin haber importado los módulos de tareas | Resuelto: `get_task` los carga bajo demanda |
| `ray status` cuenta más nodos de los esperados (p. ej. 5) | Nodos antiguos tras reiniciar workers | Ignorar; `ray.nodes()` y `GET /workers` los marcan `DEAD`. La discrepancia entre ambos no está explicada |
| Aviso de `/dev/shm` en los logs de un worker | `--shm-size` por defecto (64 MB) | Añadir `--shm-size=1g` |
| `curl` sin salida | Variable de shell sin definir, o API aún arrancando | Comprobar `echo $DS`; usar `curl -i` y esperar al arranque |
| En el terminal, `JOB=... for ...` en una sola línea da error de sintaxis | Asignación y bucle pegados | Ejecutarlos en comandos separados o con `;` |

---

## 7. Qué no cubre este montaje

- **No es tolerante a fallos de nivel 2 [Requisito para la Fase 2]**: hay un solo head, una sola API, una sola BD SQLite y un filesystem compartido; todos son puntos únicos de fallo. Si cae el head, la API no arranca y los jobs en vuelo se pierden.
- Con `max_retries=0`, si un worker muere durante un job, ese job queda `FAILED`; no se reintenta.
- Un job en vuelo cuando se reinicia la API se marca `FAILED` ("ejecución perdida") al consultarlo **[Probado por tests]**; no se ha provocado en Docker.
- Todos los nodos son contenedores en una sola máquina **[Requisito]**: los bind mounts sirven como almacenamiento compartido solo por eso.