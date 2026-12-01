# STORM — Registro experimental de la Fase 1

**Fecha de la campaña:** 1 de diciembre de 2026  
**Runtime evaluado:** Ray 2.52.0  
**Estado del documento:** borrador de resultados basado en las evidencias de la campaña ejecutada.

## 1. Objetivo y alcance

La campaña caracteriza el comportamiento de STORM sobre Ray antes de sustituir ese runtime en la siguiente fase del proyecto. Se estudian la latencia de un entrenamiento aislado, el scheduling bajo concurrencia y saturación, la relación entre la vida de una tarea y la sesión de la API, la pérdida de resultados terminados pero no sincronizados y la detección y recuperación ante la muerte de un worker.

Se ejecutaron cinco experimentos: E0, E3, E2, E2b y E1. E2c (cierre brusco de la API con un job en ejecución) no formó parte de esta campaña. Por tanto, no se extraen conclusiones experimentales sobre ese escenario.

La campaña se ejecutó sobre una única máquina física. Los contenedores representan los nodos lógicos del clúster; no constituyen dominios de fallo físicos independientes. Estos resultados no demuestran tolerancia a dos fallos simultáneos ni alta disponibilidad del sistema completo.

## 2. Entorno experimental

### 2.1 Host y software

| Elemento | Configuración observada |
|---|---|
| Sistema operativo del host | Linux 7.0.0-44-generic |
| CPU del host | 12 CPU lógicas (`nproc`) |
| Memoria del host | 15 GiB |
| Docker | 29.10.0, build fdd4b8e |
| Imagen ejecutada | `storm:ray`, ID `a1e763152d13` |
| Ray | 2.52.0 |
| Python | 3.11.18 |

### 2.2 Clúster

| Contenedor | Función | CPU configuradas | Memoria configurada | `/dev/shm` |
|---|---|---:|---:|---:|
| `storm-head` | Head de Ray, GCS, scheduler y dashboard | 0 CPU para tareas | Sin límite Docker explícito | 64 MiB |
| `storm-worker-1` | Worker Ray | 2 | 3 GiB | 1 GiB |
| `storm-worker-2` | Worker Ray | 2 | 3 GiB | 1 GiB |
| `storm-api` | FastAPI y cliente Ray | Sin límite Docker explícito | Sin límite Docker explícito | 64 MiB |

El clúster dispone de 4 CPU lógicas para tareas. Los workers y la API comparten la red Docker `storm-net`. Los datasets y artefactos se encuentran en bind mounts del host; SQLite también persiste en el host y solo la API accede a ella.

### 2.3 Workloads

| Experimento | Dataset | Tamaño de referencia documentado | Algoritmo | Jobs |
|---|---|---:|---|---:|
| E0 | AG News (train) | 33 MB | `tfidf_logreg` | 3 secuenciales |
| E3 | AG News (train) | 33 MB | `tfidf_logreg` | 8 enviados en ráfaga |
| E2 | Digit Recognizer (train) | 74 MB | `mlp` | 1 |
| E2b | Auto MPG | 18 KB | `linear_regression` | 1, más 1 reenvío |
| E1 | Digit Recognizer (train) | 74 MB | `mlp` | 1 interrumpido y 1 de recuperación |

Los tamaños corresponden a los valores consignados en la documentación de Fase 1; no se volvieron a medir durante esta campaña.

### 2.4 Secuencia de la campaña

`run_all.sh` ejecutó la secuencia siguiente:

1. Clúster recién creado: E0 y después E3.
2. Clúster recreado: E2 y después E2b.
3. Clúster recreado: E1.

`cluster_up.sh` recreó los contenedores, pero no borró SQLite ni los artefactos del host. Los jobs de cada experimento se identificaron mediante sus IDs y los datasets registrados para esa ejecución. La base de datos histórica no se reinició.

Antes de la campaña, SQLite contenía 124 jobs `SUCCEEDED` y 26 `FAILED`, sin jobs `PENDING` ni `RUNNING`. No se borraron esos registros.

### 2.5 Consideraciones de medición

El estado de los jobs en STORM se sincroniza de forma perezosa cuando se consulta `GET /jobs` o `GET /jobs/{id}`. En consecuencia, `started_at` y `finished_at` representan el momento en que STORM aplicó la sincronización, no necesariamente los instantes reales de inicio y finalización de la tarea. Para los tiempos internos de Ray se utilizaron los eventos `RUNNING`, `FINISHED` y `FAILED` de la State API cuando estaban disponibles.

En E0, el cronómetro del script comienza antes de enviar el job y termina cuando una consulta observa un estado terminal; incluye, por tanto, el envío y el intervalo de sondeo. En E3 se dispone además de eventos individuales de Ray. Las duraciones `created_at`–`finished_at` de E3 se interpretan como latencias observadas por STORM, no como tiempos exactos de ejecución.

Las horas de los logs de los scripts son locales (UTC−04:00); los eventos de Ray y los timestamps JSON se presentan en UTC. Al comparar ambos se ha tenido en cuenta esa diferencia.

## 3. E0 — Línea base de un job aislado

### Escenario

Entrenamientos secuenciales y aislados en un clúster recién creado, sin otros jobs de la campaña ejecutándose simultáneamente.

### Workload

Un dataset AG News (train) registrado para el experimento y tres jobs `tfidf_logreg` consecutivos. Cada job se espera hasta que STORM informa un estado terminal antes de enviar el siguiente.

### Afirmación bajo prueba

Un job aislado tiene una duración estable que puede utilizarse como línea base para interpretar E3 y futuras comparaciones entre implementaciones.

### Predicción / criterio esperado

- La media de las tres duraciones se encuentra entre 20 y 30 segundos.
- La dispersión es inferior al 15 %. En este experimento se define como rango relativo: `(máximo − mínimo) / media × 100`; no es desviación estándar.
- Las tres repeticiones se ejecutan en el mismo worker.

### Configuración

Clúster con dos workers de 2 CPU y 3 GiB de memoria cada uno, 4 CPU lógicas totales para Ray. Se utilizó el dataset AG News y `tfidf_logreg`. El script sondeó el estado del job cada segundo.

### Trigger del fallo

No aplica: es un workload de referencia sin inyección de fallos.

### Evidencia recogida

- `experiments/fase1/e0/20261201-134746/meta.txt`
- `nodes_antes.json` y `nodes_despues.json`
- `ray_status.txt`
- `resultados.txt`, `resumen.txt` y `run.log`

### Resultado observado

| Repetición | Job ID | Duración observada | Estado | Worker |
|---:|---|---:|---|---|
| 1 | `f10d4b69-2640-466f-aed9-f688e8c66fca` | 35,1 s | `SUCCEEDED` | `storm-worker-2` |
| 2 | `d03e64c3-08bb-496f-8156-60e586298398` | 26,2 s | `SUCCEEDED` | `storm-worker-2` |
| 3 | `8f2a8ec5-81c2-433e-b8d2-731d4a121ec1` | 26,3 s | `SUCCEEDED` | `storm-worker-2` |

La media fue **29,2 s**, el mínimo 26,2 s y el máximo 35,1 s. El rango relativo fue:

`(35,1 − 26,2) / 29,2 × 100 = 30,5 %`.

Los tres jobs fueron ejecutados por `storm-worker-2`. Los snapshots de nodos muestran que ambos workers permanecieron `ALIVE`.

### Conclusión

La predicción sobre la media se cumple: 29,2 s está dentro del intervalo de 20–30 s, aunque cerca de su límite superior. La predicción de dispersión inferior al 15 % no se cumple: el rango relativo observado fue 30,5 %. También se cumple que las tres repeticiones fueron asignadas al mismo worker.

En esta ejecución Ray concentró el workload secuencial en un único worker, pese a que había otro worker disponible. El resultado es coherente con la observación de que, bajo poca carga, el scheduler puede empaquetar tareas en un nodo en vez de repartirlas uniformemente.

### Incertidumbre restante

Solo se realizaron tres repeticiones. La primera duró 35,1 s y las dos siguientes aproximadamente 26,2 s; los datos no permiten atribuir esa diferencia a una causa concreta. E0 no guardó snapshots individuales de eventos de las tareas, por lo que la duración disponible es la medida extremo a extremo del cliente y no el intervalo exacto `RUNNING`–`FINISHED` de Ray. Esta limitación afecta especialmente a una comparación estricta con los tiempos internos recogidos en E3.

## 4. E3 — Concurrencia y saturación

### Escenario

Envío en ráfaga de ocho trabajos de clasificación de texto sobre un clúster con cuatro CPU lógicas disponibles para tareas.

### Workload

Ocho jobs `tfidf_logreg` sobre el mismo dataset AG News (train), enviados secuencialmente mediante ocho peticiones HTTP consecutivas. El envío completo duró 3,5 s. El script observó posteriormente el estado del conjunto de jobs mediante `GET /jobs` cada dos segundos.

### Afirmación bajo prueba

Ray limita la ejecución concurrente a los recursos disponibles, mantiene el excedente en cola, lo refleja en STORM como `PENDING` y `RUNNING`, distribuye el workload entre los dos workers y permite que todos los jobs terminen correctamente.

### Predicción / criterio esperado

- Los ocho jobs terminan `SUCCEEDED`.
- Se observan cuatro jobs `RUNNING` y cuatro `PENDING` durante al menos 20 s.
- `ray status`, durante la carga, muestra 4,0/4,0 CPU en uso.
- El lote completo tarda entre 55 y 75 s.
- La duración observada de cada job es entre un 10 % y un 45 % superior a la media E0.
- El reparto final es exactamente cuatro jobs por worker.

### Configuración

Mismo clúster y recursos que E0: dos workers con 2 CPU cada uno y 4 CPU lógicas totales. Se reutilizó el clúster de E0, pero se registró un dataset distinto para E3. No se enviaron otros jobs deliberadamente durante la prueba.

### Trigger del fallo

No se inyectó un fallo de componente. El trigger fue la ráfaga de ocho envíos sobre una capacidad de cuatro CPU.

### Evidencia recogida

- `experiments/fase1/e3/20261201-134933/meta.txt`
- `ray_status.txt`, incluido el snapshot `saturado`
- `sondeo.txt`
- `jobs.txt` y `resultados.txt`
- `task_events.txt`
- Ocho archivos `ray_task_<job_id>.json`
- `nodes_antes.json` y `nodes_despues.json`
- `run.log`

### Resultado observado

Los ocho jobs terminaron `SUCCEEDED`. El reparto fue exactamente cuatro en `storm-worker-1` y cuatro en `storm-worker-2`.

El snapshot `ray_status.txt` de las 17:49:55.958 UTC muestra **4,0/4,0 CPU** en uso y una demanda pendiente de CPU con **4 o más tareas/actores**. Los sondeos de STORM registraron cuatro `RUNNING` y cuatro `PENDING` desde los 14,8 s hasta los 31,0 s del cronómetro del lote. Los eventos individuales de Ray permiten acotar mejor el intervalo: las cuatro primeras tareas ya estaban en `RUNNING` a las 17:49:45.701 UTC y la primera no terminó hasta las 17:50:14.849 UTC. Por tanto, el estado de cuatro tareas ejecutándose y cuatro en cola se mantuvo durante al menos **29,148 s**.

#### Tiempos individuales

La espera en cola se calcula desde `PENDING_ARGS_AVAIL` hasta `RUNNING`; el tiempo de ejecución, desde `RUNNING` hasta `FINISHED`. La latencia observada por STORM se calcula como `finished_at − created_at` y puede incluir el retraso hasta la consulta que sincronizó el estado.

| # | Job ID (prefijo) | Worker | Espera en cola | Ejecución Ray | Latencia observada por STORM | Diferencia frente a media E0 |
|---:|---|---|---:|---:|---:|---:|
| 1 | `11916db1` | worker-2 | 0,005 s | 31,095 s | 33,099 s | +13,4 % |
| 2 | `a5a52878` | worker-2 | 0,449 s | 36,027 s | 37,399 s | +28,1 % |
| 3 | `5a69f5cb` | worker-1 | 1,038 s | 43,963 s | 46,086 s | +57,8 % |
| 4 | `9310742d` | worker-1 | 0,695 s | 43,420 s | 45,709 s | +56,5 % |
| 5 | `d93fa9cb` | worker-2 | 29,426 s | 31,308 s | 60,927 s | +108,7 % |
| 6 | `9459adea` | worker-2 | 34,773 s | 31,627 s | 67,182 s | +130,1 % |
| 7 | `08f5777a` | worker-1 | 42,878 s | 30,235 s | 73,318 s | +151,1 % |
| 8 | `c3b7e4d6` | worker-1 | 42,925 s | 30,020 s | 75,062 s | +157,1 % |

El tiempo medio de ejecución `RUNNING`–`FINISHED` de las ocho tareas fue 34,712 s; la espera media en cola fue 19,024 s. La latencia media observada por STORM (`created_at`–`finished_at`) fue 54,848 s.

El cronómetro del script registró **78,2 s** desde el inicio del primer envío hasta que una consulta observó los ocho jobs terminados. El último evento `FINISHED` de Ray ocurrió a las 17:50:59.672 UTC, es decir, **75,974 s** después del inicio del envío registrado a las 17:49:43.698 UTC. La diferencia restante corresponde al tiempo hasta que el sondeo del cliente observó el estado terminal.

### Conclusión

Se cumplen las predicciones de finalización de los ocho jobs, saturación de los cuatro recursos CPU lógicos, permanencia de cuatro tareas en ejecución con cuatro en cola durante más de 20 s y reparto 4–4 entre workers.

No se cumple la predicción del tiempo total: el cliente observó 78,2 s, por encima del límite de 75 s; incluso el último evento `FINISHED` de Ray ocurrió a los 75,974 s desde el trigger.

La predicción de que cada job tardaría entre un 10 % y un 45 % más que la media E0 no describe el lote completo. Usando la latencia observada por STORM, solo dos jobs quedan dentro de ese intervalo y seis lo superan. La mayor penalización aparece en los cuatro trabajos que esperaron en cola entre 29,4 y 42,9 s. Esta comparación es orientativa: E0 mide desde antes del envío hasta la primera observación terminal, mientras que la tabla E3 usa `created_at`–`finished_at`, y `finished_at` es el instante de sincronización, no el instante interno exacto de finalización.

El experimento demuestra que Ray limita la concurrencia según los recursos lógicos configurados, mantiene el exceso en cola y distribuye las tareas entre ambos workers. También muestra que la latencia percibida por el cliente crece considerablemente para los trabajos que esperan una segunda oleada de ejecución.

### Incertidumbre restante

La ocupación 4,0/4,0 de Ray representa recursos CPU lógicos asignados, no una medición del porcentaje de utilización física de CPU del host. No se recogió telemetría de CPU física ni memoria por proceso. La comparación individual con E0 tiene una pequeña diferencia de definición temporal y de frecuencia de sondeo. El experimento se realizó una sola vez.

## 5. E2 — Reinicio ordenado de la API con un job en ejecución

### Escenario

Reinicio ordenado de `storm-api` mientras una tarea de entrenamiento está ejecutándose en uno de los workers.

### Workload

Un job `mlp` sobre Digit Recognizer (train). La tarea había entrado en `RUNNING` en Ray antes de ejecutar `docker restart storm-api`.

### Afirmación bajo prueba

La ejecución en vuelo está vinculada a la sesión/driver de Ray Client mantenida por la API; al cerrar ordenadamente la API, Ray termina la tarea y STORM pierde el `ObjectRef` que permitía recuperar su resultado.

### Predicción / criterio esperado

- Antes del reinicio, la BD muestra el job como `PENDING`, porque no se ha consultado para sincronizarlo.
- Ray marca la tarea `FAILED` con `WORKER_DIED` en menos de 2 s desde el reinicio.
- La primera consulta posterior devuelve `FAILED` con `Ejecución perdida: el executor no la reconoce`.
- A los 100 s no existe el artefacto ni un modelo correspondiente.

### Configuración

Clúster recién recreado con dos workers de 2 CPU y 3 GiB cada uno. La API se conectó mediante Ray Client. Se mantuvo cerrado el frontend y no se realizaron consultas externas durante el escenario.

### Trigger del fallo

`docker restart storm-api`, que detiene y vuelve a iniciar el contenedor mediante el cierre ordenado de Docker.

### Evidencia recogida

- `experiments/fase1/e2/20261201-135303/meta.txt`
- `ray_jobs_antes.json` y `ray_jobs_despues.json`
- `ray_task_tras_reinicio.json` y `ray_task_final.json`
- Consulta de solo lectura de la fila SQLite antes y después de la primera consulta
- `run.log`, incluido el inventario de artefactos y la consulta de modelos

### Resultado observado

La tarea entró en `RUNNING` en Ray a las 17:53:10.993 UTC. El trigger de reinicio se registró a las 17:53:24.002 UTC: el job llevaba **13,009 s** en `RUNNING`, no aproximadamente 5 s. Antes del reinicio, la BD mostraba `PENDING`, con `started_at`, `finished_at` y `model_id` nulos.

Ray registró el evento `FAILED` con `WORKER_DIED` a las 17:53:24.192 UTC, **0,190 s** después del trigger. La primera consulta del job tras volver la API devolvió `FAILED` con el mensaje `Ejecución perdida: el executor no la reconoce`. La BD quedó en `FAILED`, sin `model_id`.

Tras esperar 100 s, el directorio del artefacto del job seguía sin existir y la consulta de modelos para el dataset/algoritmo devolvió una lista vacía. `ray_jobs_antes.json` muestra el driver Ray Client original en `RUNNING`; después del reinicio aparece como `SUCCEEDED` y se registra una nueva sesión/driver de Ray Client en `RUNNING`.

### Conclusión

Las cuatro predicciones se cumplen. La tarea en ejecución muere prácticamente al reiniciar la API, Ray la clasifica como `WORKER_DIED`, y STORM no puede recuperar el resultado porque el nuevo proceso no conserva el mapa en memoria `execution_id → ObjectRef`. No se publicó artefacto ni se registró modelo.

El experimento respalda que la vida de la tarea está ligada al driver/sesión de Ray Client de la API y que un reinicio de la API no preserva una ejecución en vuelo en esta implementación.

### Incertidumbre restante

El trigger ocurrió 13,009 s después del evento `RUNNING` real, aunque el procedimiento pretendía esperar aproximadamente 5 s después de detectar ese estado. El job seguía en ejecución, así que el escenario de fallo se produjo correctamente, pero el instante debe describirse con el valor medido. Solo se probó un reinicio ordenado, una vez y sobre un job `mlp`.

## 6. E2b — Reinicio de la API después de terminar el worker y antes de sincronizar

### Escenario

La tarea termina y escribe el artefacto, pero nadie consulta el job antes de reiniciar la API. Se estudia si el resultado puede recuperarse a partir del estado de Ray y del artefacto ya persistido.

### Workload

Un job `linear_regression` sobre Auto MPG, seguido del reenvío del mismo trabajo como un nuevo job después de comprobar la pérdida del primero.

### Afirmación bajo prueba

Un entrenamiento que ya terminó en el worker puede perderse como resultado de STORM si la API se reinicia antes de sincronizarlo, aunque el artefacto esté guardado en disco.

### Predicción / criterio esperado

- Ray registra `FINISHED` y el artefacto existe.
- La BD, sin sincronización, sigue mostrando `PENDING`.
- La primera consulta tras el reinicio devuelve `FAILED` con `Ejecución perdida: el executor no la reconoce`.
- No existe modelo para el primer job, pero el artefacto original permanece en disco como huérfano.
- Al reenviar el job se crea un modelo `SUCCEEDED` de versión 1, mientras el artefacto del primer job continúa huérfano.

### Configuración

Clúster con dos workers de 2 CPU y 3 GiB cada uno. Se registró Auto MPG y se envió `linear_regression` con `target=mpg`. No se consultó `GET /jobs` ni `GET /jobs/{id}` antes del reinicio. La espera del script se realizó mediante comprobación del archivo y del estado de la tarea en Ray, además de lectura directa y de solo lectura de SQLite.

### Trigger del fallo

`docker restart storm-api`, ejecutado después de que Ray confirmó `FINISHED` y sin que STORM hubiera sincronizado el resultado.

### Evidencia recogida

- `experiments/fase1/e2b/20261201-135532/meta.txt`
- `run.log`, con el instante de aparición del artefacto, estado Ray, fila SQLite, reinicio, primera consulta, lista de modelos e inventarios de artefactos antes y después del reenvío

### Resultado observado

El artefacto original apareció aproximadamente 5,0 s después del envío. Ray confirmó `FINISHED` y, en ese momento, la BD seguía mostrando `PENDING`, sin `model_id` ni marcas temporales de sincronización. La API se reinició inmediatamente después de la confirmación, sin consultar el job.

La primera consulta posterior devolvió `FAILED` con `Ejecución perdida: el executor no la reconoce`. Ray continuó mostrando la tarea original como `FINISHED`; sin embargo, la lista de modelos del dataset y algoritmo estaba vacía. El artefacto original `artifacts/models/85206983-c01d-40bd-b3a8-6f73dfadaefd/model.joblib` permaneció en disco.

El reenvío creó un segundo job, que terminó `SUCCEEDED`. STORM registró el modelo de versión 1, con R² 0,79015, RMSE 3,27275 y MAE 2,41978. El inventario del primer artefacto se realizó inmediatamente antes del reenvío y confirmó que seguía en disco sin modelo asociado. Después del reenvío no se volvió a consultar explícitamente la ruta del primer artefacto; por tanto, su persistencia posterior al reenvío no quedó verificada directamente en el log archivado.

### Conclusión

Las primeras cuatro predicciones se cumplen. La quinta se confirma parcialmente: el reenvío terminó `SUCCEEDED` y creó un modelo de versión 1; además, el artefacto original estaba presente antes del reenvío, pero no se realizó una última comprobación de esa ruta después de crear el segundo modelo.

El worker finalizó la tarea y publicó el artefacto, pero el reinicio de la API eliminó la única referencia en memoria que STORM utilizaba para recuperar el resultado de Ray. En la primera consulta posterior, STORM declaró perdida la ejecución, aunque Ray conservaba el estado `FINISHED` y el archivo estaba disponible. El reenvío permitió obtener un modelo mediante un segundo entrenamiento. Este experimento demuestra que la persistencia del artefacto, por sí sola, no garantiza la recuperación del resultado ni la creación del modelo.

### Incertidumbre restante

El experimento prueba un caso controlado con `linear_regression`, de ejecución corta, en un filesystem compartido del mismo host. No prueba reconciliación automática de artefactos huérfanos ni recuperación ante pérdida del propio almacenamiento. La confirmación de `FINISHED` se realizó mediante la State API de Ray; no se guardó un JSON individual de eventos de esa tarea en el directorio de evidencia, aunque el estado se registró en el log.

## 7. E1 — Crash de un worker durante un entrenamiento y recuperación

### Escenario

Se termina abruptamente el contenedor que ejecuta una tarea `mlp`, se observa la propagación del fallo y la detección de la muerte del nodo, y después se reinicia el contenedor y se envía un nuevo entrenamiento.

### Workload

Un job `mlp` sobre Digit Recognizer (train) interrumpido mediante `docker kill`, seguido por otro job `mlp` sobre el mismo dataset para comprobar la recuperación del servicio.

### Afirmación bajo prueba

Con `max_retries=0`, la muerte del worker provoca el fallo visible del job sin crear un artefacto/modelo parcial; Ray detecta posteriormente la muerte del nodo; el worker puede reincorporarse y aceptar nuevos trabajos.

### Predicción / criterio esperado

- Ray marca la tarea `FAILED` con `NODE_DIED` en menos de 1 s desde el kill.
- La primera consulta del job lo muestra `FAILED` en menos de 2 s y conserva el texto de error de Ray.
- No existe artefacto ni modelo para el job interrumpido.
- Ray y `GET /workers` siguen mostrando el worker como `ALIVE` durante al menos 10 s tras el kill.
- Ray marca el nodo `DEAD` entre 20 y 40 s después del kill.
- Tras `docker start`, vuelven a existir dos workers vivos en menos de 20 s.
- El job de recuperación termina `SUCCEEDED`.

### Configuración

Clúster recién recreado, dos workers con 2 CPU y 3 GiB cada uno. La víctima se seleccionó a partir del `node_id` asignado a la tarea `RUNNING`. Se guardaron snapshots de Ray, consultas a `GET /workers`, eventos de la tarea y logs de GCS.

### Trigger del fallo

`docker kill storm-worker-1`, que termina abruptamente el contenedor de la víctima. El evento `RUNNING` de Ray ocurrió a las 17:57:38.626 UTC y el kill se registró a las 17:57:51.441 UTC; transcurrieron **12,815 s** desde el inicio real de la tarea.

### Evidencia recogida

- `experiments/fase1/e1/20261201-135727/meta.txt`
- `kill_epoch_ms.txt`
- `ray_task.json`
- `job_final.json` y `job_recuperacion.json`
- `nodes_antes.json`, `nodes_tras_kill.json`, `nodes_tras_dead.json` y `nodes_final.json`
- `membresia.txt`, `api_workers.txt`, `ray_status.txt` y `gcs_victima.txt`
- `resumen.txt` y `run.log`

### Resultado observado

La tarea estaba ejecutándose en `storm-worker-1`. El evento Ray `FAILED` con `NODE_DIED` ocurrió a las 17:57:51.601 UTC, **0,160 s** después del instante de kill guardado en `kill_epoch_ms.txt`. La primera consulta de STORM observó el job `FAILED` a los **0,4 s** del kill y devolvió el mensaje de Ray: `Task failed because the node it was running on is dead or unavailable`.

El artefacto del job interrumpido no tenía directorio y no se creó un modelo (`model_id` nulo). La fila final tenía `metrics` nulas.

La membresía permaneció observada como `ALIVE` durante las muestras de 12,1 s, 18,2 s y 24,4 s después del kill. A los 30,7 s, `ray list nodes` lo mostró `DEAD` y `GET /workers` pasó a contar un solo worker vivo. El log de GCS registra la declaración de muerte a las 17:58:20.811 UTC, **29,370 s** después del kill, con motivo `UNEXPECTED_TERMINATION` y mensaje de fallo de health check por ausencia de suficientes heartbeats.

El snapshot `ray_status.txt` tomado después de la detección todavía incluye el nodo muerto en la sección `Active`, mientras que `nodes_tras_dead.json` lo muestra explícitamente como `DEAD`. Esto confirma una discrepancia entre las vistas de Ray consultadas: para el estado del nodo se utilizó `ray list nodes` y el log de GCS, no la lista `Active` de `ray status`.

El contenedor se reinició a las 17:58:33.924 UTC. El clúster volvió a mostrar dos workers vivos en **10,0 s**. El job de recuperación terminó `SUCCEEDED` en `storm-worker-1`, con accuracy 0,95 y F1 macro 0,94948. El snapshot final conserva el nodo antiguo como `DEAD` y muestra un nuevo `node_id` para el worker reincorporado. `GET /workers` devuelve dos workers `ALIVE` y la entrada histórica del worker muerto como `DEAD`.

### Conclusión

Las siete predicciones se cumplen con las mediciones disponibles. Ray propaga rápidamente el fallo de la tarea (`NODE_DIED`, 0,160 s) y STORM lo hace visible en la primera consulta (0,4 s). La detección de la muerte del nodo tarda mucho más: GCS lo declara `DEAD` 29,370 s después. La recuperación del contenedor permite reincorporar un worker y ejecutar un nuevo job correctamente en 10 s.

El experimento muestra que la detección del fallo de una tarea y la detección de la muerte de un nodo son procesos distintos, con escalas temporales diferentes. También revela que `ray status` puede seguir presentando como `Active` un nodo que `ray list nodes` ya identifica como `DEAD`, y que el historial de nodos muertos permanece después de reiniciar el worker.

### Incertidumbre restante

El trigger se produjo 12,815 s después del evento `RUNNING`, no 5 s. La tarea seguía en ejecución, por lo que el escenario de fallo se cumplió, pero el instante efectivo debe conservarse como dato. La transición de membresía está medida por el evento de GCS y por sondeos periódicos; estos últimos solo permiten acotar el momento en que el script la observó. La prueba cubre un worker y un único fallo, no fallos simultáneos ni la pérdida del head o de la API.

## 8. Análisis transversal

### 8.1 Scheduling y saturación

E0 muestra que Ray concentró tres trabajos secuenciales en `storm-worker-2`. E3, con ocho trabajos sobre cuatro CPU lógicas, utilizó ambos workers y completó el lote con un reparto 4–4. Los estados de Ray y STORM muestran una cola de cuatro trabajos mientras las cuatro CPU estaban asignadas. El exceso se ejecutó en oleadas y elevó la latencia de los trabajos en espera.

### 8.2 Fallo de tarea frente a fallo de nodo

E1 muestra que la tarea puede pasar a `FAILED` en 0,160 s, mientras que la membresía del nodo tarda 29,370 s en declararlo `DEAD`. No debe utilizarse un único tiempo para describir ambos procesos. La respuesta inmediata de Ray a la tarea no implica que su vista de membresía se actualice al mismo tiempo.

### 8.3 Dependencia de las tareas respecto a la API

E2 muestra que reiniciar la API durante una tarea en ejecución termina la tarea asociada a la sesión de Ray Client. E2b muestra una situación distinta: la tarea ya terminó y su artefacto está persistido, pero la API pierde el `ObjectRef` y no puede materializar el modelo. Por tanto, el sistema tiene dos casos diferenciados: pérdida de una ejecución en vuelo y pérdida del resultado de una ejecución terminada pero no sincronizada.

### 8.4 Persistencia del artefacto y consistencia del modelo

E2b demuestra que la existencia de `model.joblib` no equivale a que STORM haya registrado el modelo. Puede quedar un artefacto huérfano sin una entidad `Model` asociada. El reenvío crea un nuevo job y un nuevo artefacto, mientras el primero permanece sin reconciliar.

### 8.5 Recuperación de workers

E1 confirma que, en este montaje, reiniciar el contenedor de un worker permite que Ray registre un nuevo nodo con el mismo hostname y que la API vuelva a disponer de dos workers vivos. El nodo anterior permanece como entrada histórica `DEAD`.

## 9. Limitaciones de la campaña

1. La campaña se ejecutó sobre una sola máquina física. Los contenedores no representan dominios de fallo físicos independientes.
2. Solo se ejecutó una campaña por escenario; E0 cuenta con tres repeticiones, pero el resto de experimentos no tiene repeticiones estadísticas.
3. E0 no guardó eventos individuales `RUNNING`–`FINISHED` de Ray. La comparación de sus tiempos con E3 no utiliza límites temporales completamente homogéneos.
4. Los campos `started_at` y `finished_at` de STORM reflejan la sincronización por consulta. No deben presentarse como marcas de tiempo exactas de la ejecución.
5. La métrica 4,0/4,0 CPU de Ray representa asignación de recursos lógicos, no utilización física del host.
6. No se registró telemetría detallada del consumo de memoria y CPU de cada proceso.
7. E1 y E2 se dispararon aproximadamente 13 s después del evento `RUNNING`, aunque el procedimiento original pretendía esperar unos 5 s desde su detección.
8. E2c no se ejecutó. No se puede concluir si un `SIGKILL` de la API cambia el tiempo de vida de la tarea respecto al reinicio ordenado de E2.
9. No se probaron la caída del head, particiones de red, pérdida de paquetes, fallos simultáneos, fallo durante la publicación del artefacto ni tolerancia a dos fallos.
10. Los metadatos de las ejecuciones registran HEAD `133afde` y cuatro archivos sin commitear. El árbol de trabajo que se ejecutó no quedó identificado por un commit limpio; para una repetición futura conviene guardar el estado exacto de los scripts en un commit.

No se mantuvo un documento independiente de predicciones. Los criterios esperados se incorporan en cada registro de este documento. Los `meta.txt` contienen todavía el aviso heredado de que `PREDICCIONES.md` no estaba commiteado; ese aviso procede de la función `write_meta` del script y no representa un requisito incumplido del proyecto.

## 10. Conclusiones

La campaña permite caracterizar varios comportamientos relevantes de Ray en el montaje STORM de la Fase 1:

- Ray concentra trabajos secuenciales cuando hay poca carga y distribuye el workload entre ambos workers cuando la concurrencia satura los cuatro CPU lógicos.
- El scheduler mantiene en cola los trabajos que exceden los recursos disponibles y los ejecuta a medida que se liberan recursos.
- El fallo de una tarea puede propagarse rápidamente, mientras que la detección de la muerte del nodo tarda decenas de segundos.
- La ejecución en vuelo depende de la sesión de Ray Client mantenida por la API; reiniciar la API puede terminar esa ejecución.
- Un trabajo puede finalizar y persistir su artefacto sin que STORM llegue a registrar el modelo. Si la API pierde el `ObjectRef` antes de sincronizarlo, el artefacto queda huérfano y el job se declara perdido.
- El worker reiniciado vuelve a incorporarse al clúster y puede aceptar nuevos trabajos, aunque Ray conserva la entrada histórica del nodo muerto.

Estos resultados identifican responsabilidades que la implementación posterior de STORM deberá asumir explícitamente: persistir el estado suficiente para recuperar resultados sin depender de referencias en memoria, reconciliar artefactos sin modelo, separar el estado de tarea de la membresía de workers y mantener una cola/scheduling observable bajo saturación.

Los resultados describen el comportamiento observado en esta configuración concreta de Ray y Docker. No constituyen una demostración de tolerancia a dos fallos ni de durabilidad ante la pérdida del host o del filesystem compartido.

## 11. Inventario de evidencias

Las evidencias originales de la campaña se conservaron en las rutas siguientes:

| Experimento | Directorio |
|---|---|
| E0 | `experiments/fase1/e0/20261201-134746/` |
| E3 | `experiments/fase1/e3/20261201-134933/` |
| E2 | `experiments/fase1/e2/20261201-135303/` |
| E2b | `experiments/fase1/e2b/20261201-135532/` |
| E1 | `experiments/fase1/e1/20261201-135727/` |
| Campaña completa | `experiments/fase1/run_all/20261201-134624.log` |

Los archivos JSON de Ray, logs, sondeos, snapshots de nodos y registros de resultados son la evidencia primaria. Las capturas de pantalla, si se incorporan posteriormente, deben ser complementarias.
