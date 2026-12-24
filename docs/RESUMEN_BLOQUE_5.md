# STORM — Resumen de estado, cierre del Bloque 5 (23 dic 2026)

## Hecho (verificado)
- **La API de Python usa el clúster real.** `build_cluster(settings)` monta `RemoteJobRepository`, `RemoteModelRepository`, `RemoteDatasetRepository`, `RemoteWorkerDirectory`, `RemoteArtifactStore` y el subidor de datasets;
  `STORM_API_BACKEND=fake` solo con `STORM_ALLOW_FAKE_BACKEND=1`. 462 tests de Python (321 al empezar).
- **Cliente de `meta`** (`infrastructure/cluster/meta_client.py`): lista de endpoints, líder, `no_quorum` ⇒ reintento con el mismo id hasta 5 s, `outcome_unknown`, solo stdlib.
- **Cliente de réplicas** (`replica_client.py`): mismo algoritmo que `internal/blobclient`, **contraste Go↔Python con 28 vectores** (`TestOrderVectors` pasa), descarga verificada contra el checksum de `meta`, caché por contenido.
- **Registro de datasets desde el `api`:** pre-chequeo → subida a 3 `store` → registro con `replicas`. **Serving:** `deploy` carga antes de activar; lectura del puntero con TTL, stale-if-error y modo degradado; precarga de ML.
- **`Idempotency-Key`** opcional en `POST /jobs`; **estadísticas agregadas** por canal `api↔api` con token `node`; errores aditivos (`cluster_unavailable`, `dataset_upload_failed`, `idempotency_key_conflict`).
- **Campaña en el clúster real** (71 predicciones fijadas antes de medir, codificadas en el arnés): control 3/3, A0 6/6, A1 7/7, A2 5/6, A3 3/6 (2 no evaluables), A3d 2/2, D1 6/6, D2 7/8, D3 7/8, D4 6/6, A5 6/6, A6 4/4, A7 4/5, **A7′ 6/6**.
  Nivel 2 con la API en marcha: **4 pares representativos con 0 fallos y 0 violaciones de «exactamente una vez»**; ciclo completo (registrar dataset → job → `deploy` → inferencia) durante cada fallo.
- **Código muerto de Python retirado:** `training_tasks`, `task_registry` y el paquete `infrastructure/execution`, tras portar al runner los tests de `tfidf_logreg`, `kmeans` y `mlp` (solo se probaban por ahí).

## Decisiones
`docs/DECISIONES.md`, «Actualización del Bloque 5» (13 filas); protocolo en `docs/PROTOCOLO.md` §13; diseño y errata en `docs/API_REMOTA.md`; ficha en `docs/FICHA_BLOQUE_5.md`.

## Predicciones falladas, no evaluables y correcciones (honestas)
- **P2.6** (0,3 s frente a [1 ; 15]): estimación pesimista mía. **Pd.5** en D2 y D3 (4,6 s frente a [8 ; 60]): cota inferior mal calibrada; mecanismo sin verificar.
- **P3.2** (6,4–7,7 s frente a ≤ 3 s, 5 medidas): arranque en frío real ⇒ **precarga** (78,5 ms). Cambio de diseño **posterior a la medida**, declarado y re-medido.
- **P7.2:** la mediana ocultó la cola; cada petición esperaba el plazo de `meta` ⇒ **modo degradado**. Cambio posterior a la medida; P7.6/P7.7 se escribieron **después de ver A7** y se declaran así.
- **P3.5/P3.6 (1.ª ejecución): no evaluables.** Defecto del instrumento: registro de réplicas desfasado por el reparador. Corregido en `a3d`.
- **Mis fallos de proceso:** olvidé decir que había que reconstruir la imagen tras el parche de la precarga (dos ejecuciones de A3 corrieron código antiguo; se detectó con un control y se añadió un aviso en el arnés);
  un test mío «pasaba por el TTL» y no por la ventana que decía probar (corregido con TTL=0 y contraste); el borrador del arnés tenía un marcador y un nombre que chocaba con `http.client` (reescrito antes de usarlo);
  estuve a punto de borrar `training_tasks` sin ver que 3 algoritmos solo tenían test por ahí.

## Deudas
1. **RESUELTA tras el cierre (commits `5da5f20` y `9edd885`).** Estaba pendiente:  `LocalSink`/`LocalDatasets` (`internal/worker/local.go` y `io_test.go`), `internal/proto` (150 + 74 líneas, sin importadores) y `scripts/huerfanos.py`. Se retiran al abrir el Bloque 6 tras ver `local.go` (no estaba en el paquete).
2. **Sin explicar:** Pd.5 (¿subproceso Python frío/caliente?) y Pd.6 (11 s frente a los 6,5–8,5 s de B4). Diagnóstico barato: `ONLY="d2"` y leer `data.jobs` del JSON.
3. **Ventana tras arrancar un `api`** (hasta que acaba la precarga): no medida. **La primera petición que descubre un corte de `meta` espera 5 s.** Una lectura **sin** caché espera 5 s con `meta` sin quórum (se podría añadir un cortacircuitos al `MetaClient`).
4. **Failover entre `api` en el cliente** (la API v1 tiene una URL): se declara en el informe; **partición, F3, F4 y F16 sin probar** (Bloque 6).
5. **Huérfanos de registros concurrentes** (4 por 5 intentos): creados y medidos, **limpieza no observada** en este bloque (B4 R6b la cubre). La caché de artefactos del `api` y la de datasets del worker no tienen recolección.
6. Estadísticas: filas crudas, sin escalar; un par colgado añade hasta 1 s. Tokens `client`/`worker`/`node` comparten el entorno del contenedor. El plazo de transferencia del cliente de réplicas es por socket, no total.
7. De bloques anteriores: `meta` sin snapshots; Pre-Vote diferido; sin scrub; sin recolección de excedentes; modo rápido del reparador no medido bajo F16; `retire_ms`, `max_attempts` agotado y la rama 409 solo con test unitario; un solo host.
8. Preguntas al profesor sin respuesta (2): `api` en Python con entrenamiento en subproceso Python; subida de datasets a `store` en el registro.
9. Conferencias: llegaron los capítulos 8 y 12, no m15/m04; **falta el capítulo 9** (consistencia). Las decisiones de este bloque no se atribuyen a ninguna conferencia.
10. El sandbox del asistente no tiene Go ni Docker: todo el Go se compiló y probó en tu máquina, y la campaña la ejecutaste tú.

## Archivos tocados
**Python (`src/storm/`):** `api/{app,errors,main,settings}.py`, `api/routes/{inference,jobs,internal}.py`, `application/interfaces/{artifact_store,cluster,dataset_blobs,dataset_repository,job_repository,model_loader}.py`,
`application/services/{dataset_service,deployment_service,inference_stats_service,job_service,model_service}.py`, `domain/{dataset,model}.py`, `infrastructure/cluster/{meta_client,remote,remote_artifacts,remote_cluster,replica_client,peer_stats}.py`,
`serving/{joblib_loader,warmup}.py`. **Retirados:** `infrastructure/execution/` (`training_tasks`, `task_registry`).
**Tests:** `fake_meta`, `fake_store`, `test_meta_client`, `test_remote_repositories`, `test_replica_client`, `test_remote_serving_and_datasets`, `test_deployment_pointer_cache`, `test_api_idempotency_key`, `test_api_remote_cluster`,
`test_stats_aggregation`, `test_experiments_lib`, `test_warmup`, `test_api_node` y `test_worker_run` (modificados). **Retirados:** `test_training_tasks`, `test_task_registry`.
**Go:** `internal/blobclient/order_vectors_test.go`; `testdata/order_vectors.json`.
**Scripts:** `cluster_up.sh`, `cluster_env.sh`, `smoke_api.py`, `run_campaign_b5.sh`, `bundle_bloque_6.sh`, `experiments/{api_lib,api_experiments}.py`.
**Docs:** `API_REMOTA`, `EXPERIMENTOS_BLOQUE_5`, `FICHA_BLOQUE_5`, `RESUMEN_BLOQUE_5`, `DECISIONES`, `PROTOCOLO`, `CONTEXTO_FASE2`, `PROMPT_BLOQUE_6`. **Datos:** `experiments/fase2/api/*`.

## Declaración de IA (aporte del Bloque 5)
Claude Sonnet 5.5 (asistente conversacional, sin modo agente; **sin Go ni Docker** en su entorno, con Python y `pytest`): diseño de `API_REMOTA.md`, cliente de `meta` y de réplicas en Python, repositorios remotos, registro de datasets, caché del puntero activo con modo degradado,
precarga de ML, `Idempotency-Key`, estadísticas agregadas, servidores falsos de `meta` y `store`, arnés de campaña y sus predicciones, vectores de contraste con Go, retirada de código muerto y documentos de cierre.
Verificación: `pytest` (462) ejecutado en el sandbox y por el estudiante; controles de **mutación** (invertir carga/activación, quitar la verificación de checksum, quitar el modo degradado y el single-flight, quitar la comprobación de replay);
`TestOrderVectors` de Go ejecutado por el estudiante; campaña en el clúster real con las predicciones commiteadas **antes** de medir; revisión manual. Correcciones detectadas al medir: imagen desactualizada,
registro de réplicas desfasado en A3, espera de 5 s por petición en A7, arranque en frío del ML.
