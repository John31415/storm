BLOQUE 3 — Workers y scheduling (Fase 2 del proyecto STORM)

CONTEXTO
Proyecto final de Sistemas Distribuidos (Universidad de La Habana), tema P01. Repo STORM en Python (Fase 1 con Ray); la Fase 2 sustituye solo la parte distribuida por Go nativo. Nuestras unidades son BLOQUES (no fases). Este es el Bloque 3 de 7. Límite: 19 de diciembre de 2026. Informe de arquitectura: 1 de enero de 2027. Bloques 1 y 2 CERRADOS. Rama `native-go-runtime`.
Estado: `meta` es un grupo Raft propio de 5 réplicas con máquina de estados de datasets, jobs y modelos (Assign, Started, Commit, Fail ya existen con fencing por `attempt`). `store` y `worker` solo responden /healthz. El profesor PROHÍBE docker compose: el clúster se levanta con `scripts/cluster_up.sh` (docker run).

ADJUNTOS (en este orden)
1. docs/CONTEXTO_FASE2.md (manda sobre este prompt; avísame de contradicciones), Orientacion.md, Metodologia.md.
2. docs/PROTOCOLO.md, docs/DECISIONES.md, docs/RAFT.md, docs/RESUMEN_BLOQUE_2.md, docs/FICHA_BLOQUE_2.md, docs/EXPERIMENTOS_BLOQUE_2.md.
3. FASE1.md y EXPERIMENTOS_FASE_1.md (hallazgos H1-H10).
4. Código: pídeme primero `scripts/bundle_bloque_3.sh` (escríbelo tú y dime qué incluye) o, en su defecto, estos archivos: internal/meta/*.go, internal/raft/types.go, cmd/meta/*.go, cmd/worker/*.go, internal/{proto,httpx,config,clock,simnet,logx}/*.go, src/storm/worker/run.py, scripts/cluster_env.sh, scripts/cluster_up.sh, scripts/faults/lib.sh.
5. Conferencias m07, m03 y m04 (basa el diseño en ellas; no les atribuyas decisiones que no estén).

REGLAS DURAS
Ray prohibido. Go solo stdlib; net/http + JSON; ninguna librería que oculte una operación distribuida. Tolerar DOS fallos simultáneos (5 nodos). Contrato v1 y PROTOCOLO congelados salvo cambio justificado por escrito. La lógica no llama a time.Now(): todo por clock.Clock para tests deterministas en simnet.

OBJETIVO
Agente `worker` en Go + registro y membresía en `meta`: register con `incarnation` asignada por Raft, heartbeats, leases, asignación por el líder (menos carga primero), `claim`, `attempt` + fencing, reasignación al expirar el lease, retiro de muertos (H8), backpressure con cola acotada, ejecución del runner Python (`python -m storm.worker.run`) con kill si se pierde el lease, y eventos started/commit/fail con tiempos reales. `store` aún no existe: define una interfaz de subida de artefactos con una implementación provisional local y decláralo.

ENTREGABLES (en este orden, cada uno compila y pasa tests antes del siguiente)
1. docs/WORKERS.md ANTES del código: valores justificados de heartbeat_ms, lease_ms, max_attempts, retiro de muertos y tope de cola (con la medida del Bloque 2: elección de `meta` ≈ 0,6–0,9 s; un lease debe tolerar una elección sin reasignar en falso); semántica de `incarnation`; cómo un timeout es sospecha y no prueba; invariantes y qué test los falsaría.
2. Comandos nuevos en `internal/meta` (Register, Heartbeat, Claim/Assign automático, Expire, Retire) con tests ANTES que la lógica, sobre `simnet`.
3. Endpoints de PROTOCOLO §5 en cmd/meta.
4. Agente en cmd/worker con reloj inyectado; tests de lease perdido, worker zombi (incarnation vieja) y commit de un attempt obsoleto.
5. Prueba en el clúster real: F1 y F2 sobre un worker en ejecución (reasignación con attempt+1), worker zombi tras F3 congelado, saturación (F16, comparar con H6/H7).
6. Cierre: filas de DECISIONES.md, ficha de defensa, RESUMEN DE ESTADO, CONTEXTO_FASE2.md actualizado, DECISIONES ampliado y el prompt del Bloque 4 con la lista exacta de adjuntos.

LECCIONES DEL BLOQUE 2 (aplícalas)
- Mide el instrumento antes de culpar al sistema: `docker exec` tarda 0,25–0,29 s; toma los instantes dentro del contenedor.
- Escribe las predicciones antes de ejecutar; no las ajustes después. Las no evaluables se declaran, no se borran.
- No pegues JSON enormes: pásame solo el bloque `== resumen` y abro un JSON si algo sorprende.
- No pegues heredocs largos en el terminal (se corrompen): guarda los scripts como archivos.

CÓMO TRABAJAR
Español, directo y técnico. Entregas pequeñas y verificables. No inventes el contenido del repo: pídemelo con el comando exacto (usa `git --no-pager grep`). Cada garantía indica dónde se implementa, qué invariante la sostiene y cómo se falsaría. Distingue hecho verificado, decisión y suposición. No puedes ejecutar Docker ni mi red: lo que no verifiques en el sandbox, dilo. Commits pequeños con mensajes en inglés.
