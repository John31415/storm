> **Nota:** esta guía es válida solo en la rama `ray-prototype`. En `native-go-runtime`, `scripts/cluster_up.sh` levanta el clúster de la Fase 2.

# STORM — Guía de montaje y operación (Fase 1)

Esta guía explica cómo levantar, usar y parar el sistema. El diseño, el contrato y los hallazgos están en `docs/FASE1.md`; los experimentos, en `docs/EXPERIMENTOS_FASE_1.md`.

Todos los comandos se ejecutan desde la raíz del repositorio.

---

## 1. Requisitos

- Linux con Docker Engine usable sin `sudo`.
- Los datasets en `datasets/` (no se versionan): `ag-news`, `auto-mpg`, `digit-recognizer`, `spotify-tracks`.
- La imagen `storm:ray`.

```bash
docker --version
ls datasets/
docker image inspect storm:ray --format 'imagen {{.Id}} creada {{.Created}}'
```

Si la imagen no existe, se construye una sola vez. Puede tardar decenas de minutos, porque instala las dependencias de producción (Ray 2.52.0, FastAPI, uvicorn, scikit-learn, pandas, SQLAlchemy) con `uv`:

```bash
docker build -t storm:ray .
```

Los contenedores montan `./src` por volumen (solo lectura), así que el código que ejecutan es el del repositorio y no la copia de `src/` que lleva la imagen. Un cambio de código no exige reconstruir la imagen.

---

## 2. Arranque rápido

```bash
bash scripts/cluster_up.sh      # head, 2 workers y API (~85 s)
curl -s http://127.0.0.1:8000/workers
bash scripts/cluster_down.sh    # elimina los contenedores; no borra datos
```

Resultado esperado de `cluster_up.sh`: cuatro contenedores `Up`, `0.0/4.0 CPU` en la tabla de recursos de Ray y dos workers `ALIVE`:

```
[{"hostname":"storm-worker-2","status":"ALIVE","cpus_total":2.0},{"hostname":"storm-worker-1","status":"ALIVE","cpus_total":2.0}]
```

El dashboard de Ray queda en `http://localhost:8265`.

---

## 3. Qué hacen los scripts

### 3.1 `scripts/cluster_up.sh`

Levanta el clúster desde cero, en el orden **head → workers → API**. Solo crea y elimina **contenedores**: la base de datos, los artefactos y los datasets viven en el host y no se tocan.

| Paso | Qué hace |
|---|---|
| 0. Preparación | Comprueba que existe la imagen, crea `artifacts/` y `data/` si faltan, y crea la red `storm-net` si no existe |
| 1. Limpieza | Elimina los contenedores `storm-*` previos. Así cada arranque parte de un clúster nuevo, sin nodos muertos de ejecuciones anteriores |
| 2. Head | Arranca `storm-head` con `ray start --head --num-cpus=0`: coordina, no ejecuta tareas. Publica el dashboard (8265). Espera hasta que `ray status` responde |
| 3. Workers | Arranca `storm-worker-1` y `storm-worker-2` (2 CPU, 3 GB y `/dev/shm` de 1 GB cada uno) uniéndose al head. Espera hasta que Ray lista los dos como `ALIVE` |
| 4. API | Arranca `storm-api` (publica el 8000), conectada al head por Ray Client. Espera hasta que `GET /workers` devuelve 200 |
| 5. Resumen | Muestra los contenedores, los recursos de Ray y la lista de workers |

**Por qué ese orden.** La API se conecta al head al arrancar y no reintenta: si el head no responde, su arranque expira y el contenedor sale con código 3. El script espera a cada componente antes de lanzar el siguiente para evitarlo.

Si un paso falla, el script se detiene con un mensaje y muestra los últimos logs del componente afectado.

### 3.2 `scripts/cluster_down.sh`

Elimina `storm-api`, `storm-worker-1`, `storm-worker-2` y `storm-head`, en ese orden, y muestra los contenedores que queden. **No** borra la imagen, la base de datos, los artefactos ni los datasets.

### 3.3 Qué se levanta

| Contenedor | Función | Recursos | Puertos |
|---|---|---|---|
| `storm-head` | Head de Ray (GCS, scheduler, dashboard, Ray Client) | Sin límite; no ejecuta tareas | 8265 (publicado); 6379 y 10001, solo dentro de `storm-net` |
| `storm-worker-1` | Worker de Ray | 2 CPU, 3 GB, `/dev/shm` 1 GB | — |
| `storm-worker-2` | Worker de Ray | 2 CPU, 3 GB, `/dev/shm` 1 GB | — |
| `storm-api` | FastAPI (uvicorn) | Sin límite | 8000 (publicado) |

Los cuatro usan la misma imagen; solo cambia el comando de arranque. Todos están en la red Docker `storm-net`, donde se resuelven por nombre.

**Volúmenes** (directorios del host)

| Directorio | head | workers | API | Contenido |
|---|---|---|---|---|
| `datasets/` | solo lectura | solo lectura | solo lectura | Datos de entrada |
| `artifacts/` | lectura y escritura | lectura y escritura | solo lectura | `models/{job_id}/model.joblib` |
| `data/` | — | — | lectura y escritura | `storm.db` (SQLite) |
| `src/` | solo lectura | solo lectura | solo lectura | Código, en `/app/src` |

Los workers nunca acceden a la base de datos.

**Variables de entorno**

| Variable | Valor | Para qué |
|---|---|---|
| `STORM_DATASETS_ROOT` | `/data/datasets` | Raíz donde se resuelven las rutas relativas de los datasets |
| `STORM_ARTIFACTS_ROOT` | `/data/artifacts` | Raíz de los artefactos |
| `STORM_DATABASE_URL` | `sqlite:////data/db/storm.db` | Base de datos. Lleva **4 barras**: ruta absoluta |
| `STORM_RAY_ADDRESS` | `ray://storm-head:10001` | Conexión de la API al clúster (Ray Client) |
| `STORM_RAY_DASHBOARD_ADDRESS` | `http://storm-head:8265` | Permite distinguir un job en cola de uno en ejecución. **Sin ella, todo job no terminado figura como `RUNNING`** |
| `PYTHONPATH` | `/app/src` | Usar el código montado por volumen |
| `STORM_IMAGE` (del script) | `storm:ray` | Cambia la imagen que usa `cluster_up.sh` |

---

## 4. Recorrido de demostración

Todos los comandos, desde el host. Los ids se extraen con `python3` para no copiarlos a mano.

```bash
API=http://127.0.0.1:8000
jid() { python3 -c "import sys,json; print(json.load(sys.stdin)['id'])"; }
```

### 4.1 Registrar un dataset y entrenar

El nombre de un dataset es único (`dataset_already_exists` si se repite), así que se añade un sufijo.

```bash
NAME=auto-mpg-$RANDOM
DS=$(curl -s -X POST $API/datasets -H 'content-type: application/json' -d "{\"name\":\"$NAME\",\"path\":\"auto-mpg/auto-mpg.csv\"}" | jid)
echo $DS
JOB=$(curl -s -X POST $API/jobs -H 'content-type: application/json' -d "{\"dataset_id\":\"$DS\",\"algorithm\":\"linear_regression\",\"target\":\"mpg\"}" | jid)
echo $JOB
```

Sigue el estado. **Ojo:** el estado del job solo avanza cuando alguien lo consulta, así que hay que consultar `GET /jobs/{id}` hasta ver `SUCCEEDED`.

```bash
for i in 1 2 3 4 5 6; do curl -s $API/jobs/$JOB | python3 -c "import sys,json; j=json.load(sys.stdin); m=j.get('metrics') or {}; print(j['status'], m.get('r2'), m.get('worker'))"; sleep 5; done
```

Resultado esperado: el job pasa por `PENDING` o `RUNNING` y termina `SUCCEEDED` con R² ≈ 0,79 y el worker que lo ejecutó. El artefacto queda en `artifacts/models/<job>/model.joblib`.

### 4.2 Los cuatro algoritmos

| Dataset (`path`) | `algorithm` | `target` | Referencia observada |
|---|---|---|---|
| `auto-mpg/auto-mpg.csv` | `linear_regression` | `mpg` | R² 0,790 |
| `ag-news/ag-news-train.jsonl` | `tfidf_logreg` | `label` | accuracy 0,919; ~24 s |
| `spotify-tracks/spotify-tracks.csv` | `kmeans` | **no se envía** (si se envía, 422) | silhouette 0,181 |
| `digit-recognizer/digit-recognizer-train.csv` | `mlp` | `label` | accuracy 0,95; ~50 s |

### 4.3 Concurrencia y reparto entre workers

```bash
for i in $(seq 1 8); do curl -s -X POST $API/jobs -H 'content-type: application/json' -d "{\"dataset_id\":\"$DS\",\"algorithm\":\"linear_regression\",\"target\":\"mpg\"}" > /dev/null; done
sleep 30
curl -s $API/jobs | python3 -c "import sys,json,collections; print(collections.Counter(j['metrics']['worker'] for j in json.load(sys.stdin) if j['dataset_id']=='$DS' and j['metrics']))"
```

Esperado: ambos workers ejecutan tareas. Con tareas muy cortas el reparto puede ser desigual. `GET /jobs` también sincroniza los jobs.

### 4.4 Modelos, despliegue, inferencia y métricas

```bash
curl -s "$API/models?name=$NAME-linear_regression" | python3 -c "import sys,json; print([(m['version'], m['is_active']) for m in json.load(sys.stdin)])"
M=$(curl -s "$API/models?name=$NAME-linear_regression" | python3 -c "import sys,json; print(json.load(sys.stdin)[0]['id'])")
curl -s -X POST $API/models/$M/deploy | cut -c1-160; echo
curl -s -X POST $API/inference/$M -H 'content-type: application/json' -d '{"features":{"cylinders":4,"displacement":120,"horsepower":90,"weight":2500,"acceleration":15,"model year":78,"origin":1}}'; echo
curl -s $API/inference/stats
```

- Cada entrenamiento crea la versión siguiente del modelo y la activa. `deploy` sobre una versión anterior es un **rollback**. Solo el modelo activo sirve inferencia (409 si no).
- Modelos de texto (AG News): `{"features":{"text":"..."}}`. Modelos de Digits: 784 features, `pixel0` a `pixel783`.
- La primera inferencia tras un reinicio de la API es más lenta, porque carga el artefacto en memoria.

---

## 5. Operación diaria

### 5.1 Parar y volver a arrancar

```bash
bash scripts/cluster_down.sh
bash scripts/cluster_up.sh
```

La base de datos y los modelos sobreviven. Como `cluster_up.sh` recrea todos los contenedores, la lista de workers vuelve a estar limpia.

### 5.2 Aplicar un cambio de código

El código va por volumen: basta con volver a levantar el clúster, sin reconstruir la imagen.

```bash
bash scripts/cluster_up.sh
```

> **Antes de reiniciar la API (o todo el clúster), comprueba que no hay jobs en vuelo ni sin sincronizar.** Reiniciar la API tiene dos efectos:
> - Un job **en ejecución** muere con ella: Ray mata la tarea cuando termina la sesión de la API.
> - Un job **ya terminado pero no consultado** queda `FAILED` ("ejecución perdida") y su artefacto queda en disco sin modelo.
>
> `GET /jobs` sincroniza los jobs al consultarlos, así que una consulta antes de reiniciar evita lo segundo y muestra lo primero:
>
> ```bash
> curl -s $API/jobs | python3 -c "import sys,json,collections; print(dict(collections.Counter(j['status'] for j in json.load(sys.stdin))))"
> ```
>
> Si no aparece ningún `PENDING` ni `RUNNING`, es seguro reiniciar. El porqué está en `docs/FASE1.md` (H1 y H2).

### 5.3 Datos persistentes

- La base de datos (`data/storm.db`) y los modelos (`artifacts/`) sobreviven a cualquier reinicio de contenedores.
- **Operación destructiva, solo para empezar de cero.** Borrar `data/storm.db` pierde datasets, jobs, modelos y logs registrados; borrar `artifacts/models/` pierde los modelos. Los artefactos los crea `root` con permisos `0600`, así que se borran desde un contenedor, con el clúster parado:

```bash
bash scripts/cluster_down.sh
docker run --rm -v "$(pwd)/artifacts:/a" storm:ray sh -c 'rm -rf /a/models'
rm -f data/storm.db
```

**No borres uno sin el otro:** la BD referenciaría artefactos inexistentes, y la inferencia daría 503 `model_artifact_unavailable`.

### 5.4 Artefactos sin modelo

Un artefacto en disco sin modelo en la BD puede aparecer por el efecto descrito en 5.2. Para listarlos y ver cuándo se escribió cada uno frente a cuándo se marcó su job como `FAILED`:

```bash
python3 scripts/huerfanos.py
```

El script es de solo lectura.

---

## 6. Problemas conocidos y qué hacer

| Síntoma | Causa | Qué hacer |
|---|---|---|
| `ray status` muestra 1 nodo justo después de arrancar un worker | El worker aún se registra | Esperar 20-30 s y repetir. `cluster_up.sh` ya espera |
| La API no arranca; log `ray client connection timeout`, `Application startup failed`, salida con código 3 | `storm-head` no estaba corriendo | `bash scripts/cluster_up.sh`. Si se arranca a mano: head primero, esperar y luego la API |
| `storm-head` aparece `Exited (255)` | Causa sin identificar (ocurrió dos veces durante el desarrollo; sus logs no muestran error) | `docker logs storm-head` y volver a levantar con `cluster_up.sh` |
| `curl` al puerto 8000 devuelve `Connection reset` aunque la API responde desde dentro del contenedor | **[Hipótesis]** Interferencia de una VPN en el host; no confirmada | Apagar la VPN y repetir |
| `ray.init("storm-head:6379")` desde la API se queda buscando `node_ip_address.json` | La API no es nodo de Ray | Usar Ray Client: `ray://storm-head:10001` |
| Job `FAILED` con `UnknownTask` | Un worker ejecutó la tarea sin haber importado los módulos de tareas | Resuelto: `get_task` los carga bajo demanda. Si reaparece, comprobar que el volumen de `src/` está montado |
| Job `FAILED` con "Ejecución perdida: el executor no la reconoce" | La API se reinició mientras el job estaba en curso o sin consultar | Ver 5.2. Reenviar el job |
| Job `FAILED` con "Task failed because the node it was running on is dead" | Murió el worker que ejecutaba el job | Reenviar el job. No hay reintentos automáticos |
| `ray status` cuenta más nodos de los esperados | `ray status` lista como activos también los nodos muertos | Usar `ray list nodes` y `GET /workers`, que los marcan `DEAD`. `cluster_up.sh` limpia la lista. La discrepancia sigue sin explicar |
| Aviso de `/dev/shm` en los logs de un worker | `/dev/shm` pequeño (64 MB por defecto) degrada el object store de Ray | `cluster_up.sh` ya pone `--shm-size=1g` en ambos workers |
| `curl` sin salida | Variable de shell sin definir, o la API aún arrancando | Comprobar `echo $DS`; usar `curl -i` y esperar al arranque |
| Error de sintaxis al pegar `JOB=... for ...` en una sola línea | Asignación y bucle pegados | Ejecutarlos en comandos separados o separarlos con `;` |
| Un bloque largo pegado en el terminal sale corrupto | El pegado de varias líneas con bucles y continuaciones no es fiable | Guardar el bloque en un script y ejecutarlo con `bash` |
| No se pueden leer ni borrar artefactos desde el host | Los crea `root` con permisos `0600` | Hacerlo desde un contenedor (ver 5.3) |

---

## 7. Qué no cubre este montaje

No es tolerante a fallos: hay un solo head, una sola API, una sola base de datos SQLite y un filesystem compartido de un único host. Todos son puntos únicos de fallo, y la tolerancia a dos fallos simultáneos queda para la Fase 2 (ver `docs/FASE1.md`, §8). Todos los "nodos" son contenedores de una sola máquina, y los bind mounts sirven como almacenamiento compartido solo por eso.

---

## Apéndice: equivalente manual de `cluster_up.sh`

Lo que automatiza el script, comando a comando, para quien quiera entender cada pieza. Desde la raíz del repo. Las esperas entre pasos son las mismas que hace el script (`ray status` responde; 2 workers `ALIVE`; `GET /workers` devuelve 200).

```bash
ROOT=$(pwd)
mkdir -p artifacts data
docker network create storm-net            # si ya existe, avisará y puedes seguir
docker rm -f storm-api storm-worker-1 storm-worker-2 storm-head 2>/dev/null
```

**Head**

```bash
docker run -d --name storm-head --network storm-net --hostname storm-head \
  -p 8265:8265 \
  -v "$ROOT/datasets:/data/datasets:ro" -v "$ROOT/artifacts:/data/artifacts" \
  -e STORM_DATASETS_ROOT=/data/datasets -e STORM_ARTIFACTS_ROOT=/data/artifacts \
  -e PYTHONPATH=/app/src -v "$ROOT/src:/app/src:ro" \
  storm:ray \
  ray start --head --node-ip-address=storm-head --port=6379 \
  --dashboard-host=0.0.0.0 --num-cpus=0 --block
```

Espera a que `docker exec storm-head ray status` responda.

**Workers** (repetir con `storm-worker-2`)

```bash
docker run -d --name storm-worker-1 --network storm-net --hostname storm-worker-1 \
  --cpus=2 --memory=3g --shm-size=1g \
  -v "$ROOT/datasets:/data/datasets:ro" -v "$ROOT/artifacts:/data/artifacts" \
  -e STORM_DATASETS_ROOT=/data/datasets -e STORM_ARTIFACTS_ROOT=/data/artifacts \
  -e PYTHONPATH=/app/src -v "$ROOT/src:/app/src:ro" \
  storm:ray \
  ray start --address=storm-head:6379 --node-ip-address=storm-worker-1 --num-cpus=2 --block
```

Espera a que `docker exec storm-head ray status` muestre 3 nodos y `0.0/4.0 CPU`.

**API**

```bash
docker run -d --name storm-api --network storm-net --hostname storm-api \
  -p 8000:8000 \
  -v "$ROOT/datasets:/data/datasets:ro" -v "$ROOT/artifacts:/data/artifacts:ro" \
  -v "$ROOT/data:/data/db" \
  -e STORM_DATASETS_ROOT=/data/datasets -e STORM_ARTIFACTS_ROOT=/data/artifacts \
  -e STORM_DATABASE_URL=sqlite:////data/db/storm.db \
  -e STORM_RAY_ADDRESS=ray://storm-head:10001 \
  -e STORM_RAY_DASHBOARD_ADDRESS=http://storm-head:8265 \
  -e PYTHONPATH=/app/src -v "$ROOT/src:/app/src:ro" \
  storm:ray
```

Verificación: `curl -i http://127.0.0.1:8000/workers` debe devolver 200 con dos workers `ALIVE`. El head no aparece en esa lista.
