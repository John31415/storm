BLOQUE 4 — `store`: blobs replicados (Fase 2 del proyecto STORM)

CONTEXTO
Proyecto final de Sistemas Distribuidos (Universidad de La Habana), tema P01. Repo STORM en Python (Fase 1 con Ray); la Fase 2 sustituye solo la parte distribuida por Go nativo. Nuestras unidades son BLOQUES (no fases). Este es el Bloque 4 de 7. Límite: 22 de diciembre de 2026. Informe de arquitectura: 1 de enero de 2027. Bloques 1, 2 y 3 CERRADOS. Rama `native-go-runtime`.
Estado: `meta` es Raft propio de 5 réplicas con datasets, jobs, modelos, membresía de workers, leases, scheduling y fencing; el agente `worker` en Go funciona en el clúster real. `store` solo responde /healthz. El artefacto y el dataset son LOCALES al nodo (`LocalSink`, `LocalDatasets`, provisionales: replicas=[node_id]). Prohibido docker compose: `scripts/cluster_up.sh` (docker run). Los binarios Go van dentro de la imagen: tras cambiar Go, `bash scripts/build_image.sh`.

ADJUNTOS (en este orden)
1. docs/CONTEXTO_FASE2.md (manda sobre este prompt; avísame de contradicciones), Orientacion.md, Metodologia.md.
2. docs/PROTOCOLO.md (§5.5, §6), docs/DECISIONES.md, docs/WORKERS.md, docs/RESUMEN_BLOQUE_3.md, docs/FICHA_BLOQUE_3.md, docs/EXPERIMENTOS_BLOQUE_3.md.
3. FASE1.md (H2, H9) y EXPERIMENTOS_FASE_1.md si hace falta.
4. Código: `bash scripts/bundle_bloque_4.sh` genera `bloque4_codigo.tar.gz`; adjúntalo.
5. Conferencias m08, m11 y m07 (basa el diseño en ellas; no les atribuyas decisiones que no estén).

REGLAS DURAS
Ray prohibido. Go solo stdlib; net/http + JSON; ninguna librería que oculte una operación distribuida. Tolerar DOS fallos simultáneos (5 nodos, RF=3). Contrato v1 y PROTOCOLO congelados salvo cambio justificado por escrito. La lógica no llama a time.Now(): todo por clock.Clock.

OBJETIVO
`store` real: blobs inmutables con checksum SHA-256; escritura atómica local (temporal + fsync + rename); RF=3 con replicación elegida por el cliente; el worker sube el artefacto a 3 `store` y reporta en `commit` las réplicas confirmadas (`meta` solo las registra); lectura desde cualquier réplica con verificación de checksum; reparación de réplicas perdidas (restaurar RF=3); reconciliación de huérfanos (blob sin commit: promover o limpiar); datasets replicados (sustituir `LocalDatasets`/lectura de `datasets/` del nodo). `LocalSink` y `LocalDatasets` se sustituyen detrás de las MISMAS interfaces (`ArtifactSink`, `DatasetSource`).

ENTREGABLES (en este orden, cada uno compila y pasa tests antes del siguiente)
1. docs/STORE.md ANTES del código: cuándo un artefacto es durable (3 copias confirmadas Y registradas por Raft); qué pasa con 2 `store`/2 nodos caídos (≥1 copia); escritura con solo 3 nodos vivos (¿RF=3 exacto o quórum menor?); política de reparación y sus temporizadores justificados con medidas; qué reconcilia el reconciliador y quién lo ejecuta (¿líder de `meta`?); invariantes y qué test los falsaría.
2. Núcleo `internal/store` (disco, WAL no necesario; atomicidad por rename; checksum al leer) con tests ANTES que la lógica, incluida la caída a mitad de escritura.
3. Rutas de PROTOCOLO §6 en cmd/store (PUT/GET/HEAD /v1/blobs/{key}, roles, 409 blob_conflict, 422 checksum_mismatch).
4. Cliente de réplicas en `internal/worker` (sink RF=3) y comando de `meta` que registra/actualiza réplicas (incluida la reparación).
5. Reparador y reconciliador (con reloj inyectado, tests sobre simnet).
6. Prueba en el clúster real: F1/F2 sobre un `store`, dos `store` o dos nodos caídos, artefacto legible tras perder 2 réplicas, reparación hasta RF=3, huérfano creado a propósito (blob sin commit). Predicciones escritas ANTES.
7. Cierre: filas de DECISIONES, ficha de defensa, RESUMEN, CONTEXTO actualizado y prompt del Bloque 5.

PRIMERO, COMPRUEBA ESTO (deudas del Bloque 3)
- Control positivo del contador de huérfanos del arnés (debe dar 1 con un `mlp` en curso).
- Que `training_tasks`/`task_registry` (código Python muerto) siguen o no: `git --no-pager grep -n "training_tasks\|task_registry" -- src | head`.
- Que `internal/proto/proto.go` sigue desalineado con el servidor (nonce, slots, dataset.path): decide si se alinea aquí.
- Que `cluster_env.sh` fija `STORM_WORKER_*` y `STORM_META_LEASE_MS`/`MAX_*` (hoy valen los defaults).

LECCIONES DE LOS BLOQUES 2 Y 3 (aplícalas)
- Mide el instrumento antes de culpar al sistema (un `grep` que se auto-coincidía dio «2 huérfanos»; un sondeo a un nodo congelado inflaba 1 s). Toma los instantes del fallo dentro del contenedor.
- Un contador que solo ve ceros necesita un control positivo.
- Escribe las predicciones antes de ejecutar; no las ajustes. Las no evaluables se declaran.
- Reconstruye la imagen tras tocar Go y parte de un clúster limpio (`bash scripts/cluster_fresh.sh`): los volúmenes conservan estado de pruebas anteriores.
- No pegues JSON enormes ni heredocs largos; guarda scripts como archivos.

CÓMO TRABAJAR
Español, directo y técnico. Entregas pequeñas y verificables. No inventes el contenido del repo: pídemelo con el comando exacto (usa `git --no-pager grep`). Cada garantía indica dónde se implementa, qué invariante la sostiene y cómo se falsaría. Distingue hecho verificado, decisión y suposición. No puedes ejecutar Docker ni mi red: lo que no verifiques en el sandbox, dilo. Commits pequeños con mensajes en inglés.
