# STORM — Resumen de estado, cierre del Bloque 4 (20 dic 2026)

## Hecho (verificado)
- **`store` real:** núcleo de disco (blobs inmutables con cabecera-checksum, `link(2)`, `fsync`, lectura verificada, cuarentena de corruptos), rutas PUT/GET/HEAD/DELETE, `pull`, inventario, matriz de roles (`internal/store`, `cmd/store`). Tests con inyección de caídas en 5 puntos y `-race`.
- **Cliente de réplicas** compartido (`internal/blobclient`): RF=3 exacto, candidatos por rendezvous, reintento hasta plazo, lectura verificada con caché por contenido. `StoreSink`/`StoreDatasets` sustituyen a `LocalSink`/`LocalDatasets` detrás de las mismas interfaces. `cmd/blobctl` (put/get/ls/seed-dataset) en la imagen.
- **`meta`:** `min_replicas` en `commit` y datasets (I4), `Dataset.Replicas`, comando `set_replicas` (CAS), fail-fast si `MIN_REPLICAS` > nodos.
- **Reparador y reconciliador** en el líder (`internal/meta/repair.go`): funciones puras `PlanRepair`/`PlanOrphans`, bucle con gracia por observación del líder, `NextWait` (modo rápido) y orden por riesgo.
- **Clúster real:** humo de extremo a extremo (3 réplicas físicas) y campaña R0–R7b (+ R1/R2 repetidos y regresión). Safety: lecturas 100 %, job nuevo en exactamente los nodos vivos (10/10 en R2, 3/3 en R3 y R4), 0 borrados de datos vivos.
- Commits: `0d769d1` … `9ed3a95` en `native-go-runtime` (store, blobclient, meta, worker, scripts, experimentos).

## Decisiones
`docs/DECISIONES.md`, sección «Actualización del Bloque 4»; diseño y parámetros en `docs/STORE.md` (borrador + estado final); enmiendas de frontera en `docs/PROTOCOLO.md` §12.

## Predicciones falladas, no evaluables y correcciones (honestas)
- **R1:** mediana dentro del rango pero máximo 11,04 s (1.ª serie) y 11,82 s (2.ª) fuera de él; **R2:** mediana 10,17 s (1.ª serie) fuera del rango. Causa: backlog y tope de 2 copias por tick (confirmada con los eventos `blob_repaired`, en pares cada ≈ 2,04 s). Mis predicciones no contaban el backlog del arnés.
- **R0:** tiempos de siembra por debajo del rango (0,98 s y 1,74 s): estimación pesimista.
- **R7:** mal formulada (el reparador puede copiar a otro nodo); 3/5 en su observable; sustituida por **R7b**, post-hoc y declarada.
- **R1'/R2' (tras el cambio):** cumplen P-a/P-b/P-c salvo dos cotas inferiores (6,47 s < 7,0 s; 7,10 s < 7,2 s).
- **R6/R6b:** la primera ejecución murió por un defecto del arnés (`blobctl put` con el token `client` en `models/*` recibe 403). Corregido (`tokenFor`) y repetido.
- Triple 6,289 s idéntico al ms en R1 (1.ª serie): sin explicar.
- Cambio de diseño **posterior a la medida** (`NextWait`, orden por riesgo): declarado y re-medido; R3–R7b se repitieron tras él.
- Fallos de proceso míos: el parche `0003` se llevó `ValidKey` (arreglado el mismo día); un test `-race` de mi backend de pruebas (corregido); un test de `cmd/meta` con réplica `w1` inexistente.

## Deudas
1. **`internal/proto/proto.go` sigue desalineado** con el servidor (D6 aprobada, no ejecutada).
2. **Código muerto:** `LocalSink`/`LocalDatasets` (sin uso); `training_tasks`/`task_registry` (Python, sin Ray, solo los usan sus tests): retirar o conservar (decidir en B5).
3. **Sin recolección** de excedentes ni del caché de datasets; **sin scrub** (corrupción en reposo de un blob no leído).
4. Modo rápido del reparador no medido bajo F16 ni con cientos de blobs; el tope es por número de copias, no por bytes.
5. `meta` sin snapshots: el log crece con `set_replicas` (Bloque 2). Pre-Vote diferido (Bloque 2).
6. `api` de Python sigue con `FakeCluster`; los datasets se siembran con `blobctl` (equivalente Go temporal). Un dataset por ruta ya no se puede entrenar.
7. Partición de red con `store` y tres fallos: no probados (Bloque 6). n = 3–5, un solo host.
8. Preguntas al profesor sin respuesta (2): `api` en Python + subproceso de entrenamiento; subida de datasets a `store` en el registro.
9. De bloques anteriores: `retire_ms`, `max_attempts` agotado y la rama 409 en clúster solo con test unitario; `Pdeathsig` solo cubre al hijo directo; coste por tick del scheduler con muchos jobs sin medir.
10. El sandbox del asistente no tiene Go ni Docker: todo el código Go de este bloque se compiló y probó en tu máquina, no en el sandbox.

## Archivos tocados
`cmd/{store,blobctl,worker,meta}/main.go`; `internal/store/*`; `internal/blobclient/*`; `internal/worker/{storeio.go,agent.go}` y `storeio_test.go`; `internal/meta/{commands,entities,errors,state,server,worker_server,worker_settings,replicas,repair,storeapi}.go` y tests (`replicas_test.go`, `repair_test.go`, `repair_order_test.go`); `Dockerfile`; `scripts/{cluster_env.sh,cluster_up.sh,smoke_worker.py,run_campaign_b4.sh,bundle_bloque_5.sh,experiments/store_experiments.py,experiments/worker_experiments.py}`; `docs/{STORE,EXPERIMENTOS_BLOQUE_4,FICHA_BLOQUE_4,RESUMEN_BLOQUE_4,DECISIONES,PROTOCOLO,CONTEXTO_FASE2,PROMPT_BLOQUE_5}.md`; `experiments/fase2/store/*`.

## Declaración de IA (aporte del Bloque 4)
Claude Sonnet 5.5 (asistente conversacional, sin modo agente, sin Go ni Docker en su entorno): diseño de `STORE.md`, implementación del núcleo `store`, cliente de réplicas, comandos de `meta`, reparador y reconciliador, tests, arnés de experimentos, predicciones y documentos de cierre. Verificación: `go test -race` en cada paso (ejecutado por el estudiante), tests con inyección de caídas y propiedades con semillas, humo y campaña en clúster real con predicciones fijadas antes de medir, revisión manual. Correcciones detectadas al medir: cabecera de checksum en el fichero (mi borrador lo cachearía en memoria), defecto del token en `blobctl`, backlog del reparador.
