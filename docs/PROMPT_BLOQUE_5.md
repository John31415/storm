BLOQUE 5 — Integración Python real (Fase 2 del proyecto STORM)

CONTEXTO
Proyecto final de Sistemas Distribuidos (Universidad de La Habana), tema P01. Repo STORM en Python (Fase 1 con Ray); la Fase 2 sustituye solo la parte distribuida por Go nativo. Nuestras unidades son BLOQUES (no fases). Este es el Bloque 5 de 7. Límite: 25 de diciembre de 2026. Informe de arquitectura: 1 de enero de 2027. Bloques 1 a 4 CERRADOS. Rama `native-go-runtime`.
Estado: el clúster Go está completo: `meta` (Raft de 5 réplicas con datasets, jobs, modelos, membresía, scheduling, fencing, registro de réplicas, reparador y reconciliador), `store` (blobs RF=3 verificados) y `worker` (StoreSink y StoreDatasets). La API de Python sigue con `FakeCluster` (`STORM_API_BACKEND=fake`) y los datasets se siembran con `blobctl` (Go, temporal). Prohibido docker compose: `scripts/cluster_up.sh` (docker run). Los binarios Go van dentro de la imagen.

ADJUNTOS
Ya están en el proyecto (no los adjunto): CONTEXTO_FASE2.md, DECISIONES.md, PROTOCOLO.md (§11 y §12 = enmiendas de B3 y B4), Orientacion.md, Metodologia.md. CONTEXTO_FASE2.md manda sobre este prompt; avísame de contradicciones.
En este chat: docs/STORE.md, docs/WORKERS.md, docs/RESUMEN_BLOQUE_4.md, docs/FICHA_BLOQUE_4.md, bloque5_codigo.tar.gz (lo genera `bash scripts/bundle_bloque_5.sh`) y las conferencias m15 y m04 (basa el diseño en ellas; no les atribuyas decisiones que no estén). Si necesitas FASE1.md (contrato v1, H1–H10), EXPERIMENTOS_BLOQUE_4.md o RAFT.md, pídemelos.

REGLAS DURAS
Ray prohibido. Go solo stdlib; net/http + JSON; ninguna librería que oculte una operación distribuida. En Python, el cliente HTTP puede ser la stdlib (`urllib`) o `httpx` ya presente en el proyecto: lo que no puede hacer es ocultar la elección del líder, el reintento ni la réplica. Tolerar DOS fallos simultáneos (5 nodos). Contrato v1 y PROTOCOLO congelados salvo cambio justificado por escrito.

OBJETIVO
Que la API de Python use el clúster real y sea tolerante al doble fallo:
1. `Remote*Repository` (jobs, modelos, datasets) contra `meta`, con cliente de lista de endpoints (nodo propio primero, `not_leader`/red ⇒ siguiente, `no_quorum` ⇒ resultado desconocido y reintento idempotente, 4xx definitivo), siguiendo `HTTPMeta` de Go (`internal/worker/httpmeta.go`).
2. `RemoteArtifactStore`: lee el artefacto de cualquier réplica registrada con verificación SHA-256, mismo algoritmo y mismo orden de candidatos que `internal/blobclient/client.go` (PROTOCOLO §12.4).
3. Registro de datasets desde el `api`: leer → subir a 3 `store` (RF=3, mismo cliente Python) → registrar en `meta` con `blob_key`, `checksum` y `replicas`. Un fallo a mitad deja un blob huérfano que limpia el reconciliador.
4. Serving: puntero del modelo activo en Raft; decidir la lectura de `meta` para inferencia (pendiente: ReadIndex vs lease vs seguidor) con caché; cualquier `api` carga el artefacto desde cualquier réplica. `activate` valida con `JoblibModelLoader` ANTES de llamar a `meta` (garantía 5 de v1).
5. `queue_full` (503) ⇒ `submission_failed` (503) sin crear job. Errores normalizados `{"error","detail"}`.
6. Estadísticas de inferencia agregadas consultando a todos los nodos (consistencia eventual declarada).
7. Tokens: `api` usa el rol `client` hacia `meta` y `store`.
8. Retirar `STORM_API_BACKEND=fake` del camino de producción (puede quedar para tests unitarios). Decidir y ejecutar la retirada del código muerto (`LocalSink`, `LocalDatasets`, `training_tasks`, `task_registry`, `scripts/huerfanos.py`) con tus pruebas en verde.

ENTREGABLES (en este orden, cada uno con tests antes de avanzar)
1. docs/API_REMOTA.md ANTES del código: qué operaciones hace cada endpoint de la API pública contra `meta`/`store`, qué pasa con cada fallo (líder caído, `no_quorum`, réplica caída, respuesta perdida, duplicado), lectura de inferencia (decisión y razón), invariantes y qué test los falsaría. Distingue hecho, decisión, suposición.
2. Cliente de `meta` y `Remote*Repository` con tests sobre un servidor HTTP falso (líder que cambia, `not_leader`, `no_quorum`, timeout).
3. Cliente de réplicas y `RemoteArtifactStore`; registro de datasets desde el `api`.
4. Serving y estadísticas agregadas.
5. Prueba en el clúster real (api en `800X`): contrato v1 de extremo a extremo; F1/F2 sobre `api`, `meta` y `store`; doble fallo con la API en marcha; reintento tras respuesta perdida. Predicciones escritas ANTES.
6. Cierre: filas de DECISIONES, ficha de defensa, RESUMEN, CONTEXTO actualizado y prompt del Bloque 6.

PRIMERO, COMPRUEBA ESTO
- Que la suite Python pasa tal como está: `uv run pytest -q 2>&1 | tail -5` (CONTEXTO dice 316 tests, a reconfirmar).
- Que `go build ./... && go test -count=1 ./...` pasa en `native-go-runtime`.
- Estado de la deuda `internal/proto/proto.go` (desalineado con el servidor): decide si se alinea o se elimina el paquete.
- Dónde viven hoy los modelos de respuesta de la API (`src/storm/api/schemas/`) para mantener el contrato v1.

LECCIONES DE LOS BLOQUES 2 A 4 (aplícalas)
- Mide el instrumento antes de culpar al sistema; toma los instantes del fallo dentro del contenedor. Un contador que solo ve ceros necesita control positivo.
- Escribe las predicciones antes de ejecutar y no las ajustes; las no evaluables se declaran; un cambio de diseño posterior a la medida se declara y se re-mide (hecho en B4 con R1/R2).
- Tus predicciones deben contar el trabajo acumulado del propio arnés (backlog) y los defectos de rol/token del instrumento (en B4 falló `blobctl put` con el rol equivocado).
- Reconstruye la imagen tras tocar Go o Python (`bash scripts/build_image.sh`) y parte de un clúster limpio (`bash scripts/cluster_fresh.sh`). Una imagen tarda ~40 s con caché.
- No pegues JSON enormes ni heredocs largos; guarda scripts como archivos. Los parches se entregan como `.patch` generados con `git format-patch`; si un fichero puede estar reformateado con `gofmt`, entrega un script con regex que aborte sin escribir.

CÓMO TRABAJAR
Español, directo y técnico. Entregas pequeñas y verificables. No inventes el contenido del repo: pídemelo con el comando exacto (usa `git --no-pager grep`). Cada garantía indica dónde se implementa, qué invariante la sostiene y cómo se falsaría. Distingue hecho verificado, decisión y suposición. **El sandbox no tiene Docker ni Go (compilo y pruebo yo); para Python puedes ejecutar pytest si las dependencias están en el sandbox: dilo si no.** Commits pequeños con mensajes en inglés.
