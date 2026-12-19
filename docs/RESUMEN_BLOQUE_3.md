# STORM — Resumen de estado, cierre del Bloque 3 (19 dic 2026)

## Hecho (verificado)
- `meta`: `register` (incarnation por Raft, `nonce`), `heartbeat` y `claim` (lecturas ReadIndex), `assign` automático, `expire`, `retire`, cola acotada, rutas de PROTOCOLO §5. Tests de propiedades sobre Raft real con semillas (`TestSchedulerOnRealRaftSurvivesLeaderFailover`).
- `internal/worker` + `cmd/worker`: agente con reloj inyectado (registro, latido, claim, autoexpiración, `revoke`, fencing, reintento de eventos terminales), `HTTPMeta`, `ExecRunner` (grupo de procesos, `Pdeathsig`), `LocalSink`, `LocalDatasets`, ajustes por entorno. Mutantes manuales M1–M4 y M3b, `Pdeathsig` y kill de grupo.
- Clúster real de 5 nodos: humo de extremo a extremo (10,7 s), campaña P1–P8 (`docs/EXPERIMENTOS_BLOQUE_3.md`). **Safety:** 1 modelo por job en los 20 jobs con fallo; dos fallos simultáneos (P7) y nodo congelado (P3) terminan en `SUCCEEDED`.

## Decisiones
`docs/DECISIONES.md`, sección «Actualización del Bloque 3»; valores y justificación en `docs/WORKERS.md`.

## Predicciones falladas, no evaluables y correcciones (honestas)
- P1: la mediana (6,27 y 6,73 s) quedó 0,1–0,5 s por debajo de 6,8 s: pesimista.
- P1b (`started` del attempt 2) y «5 primeros en 5 workers distintos» de P4: **no evaluables**.
- P3: se cumple el observable, pero por `self_lease_expired`, no por 409 (mecanismo distinto al predicho).
- P5: cumple en el límite inferior (16); causa no confirmada.
- Defectos del arnés en la primera serie (huérfanos y sondeo de nodo congelado): P1 y P3 se repitieron; las dos series se conservan.
- Defecto del runner (sobrevivía al `kill -9` del worker): corregido y probado.

## Deudas
1. ~~Control positivo de huérfanos~~ **Hecho (19 dic):** 1 en el nodo con un `mlp` en curso, 0 en los demás.
2. `cluster_env.sh` no fija `STORM_WORKER_*`, `STORM_META_LEASE_MS`, `STORM_META_MAX_*`: valen los defaults del código (coinciden con WORKERS.md §6), pero deben fijarse para que todas las réplicas coincidan.
3. `internal/proto/proto.go` desalineado con el servidor (`nonce`, `slots`, `cpus` entero, `dataset.path`); el agente usa tipos propios. Una sola fuente de verdad pendiente.
4. Sink y datasets locales (provisional): un nodo perdido pierde sus artefactos (Bloque 4).
5. `Pdeathsig` solo cubre al hijo directo; solo Linux.
6. `retire_ms`, `max_attempts` agotado y la rama 409 en clúster: solo tests unitarios.
7. Coste por tick del scheduler con muchos jobs sin medir (el estado creció a 50 281 jobs en un volumen del Bloque 2); sin snapshots.
8. P8 infiere `expire_worker` (no lo lee del log).
9. Retirada de `training_tasks`/`task_registry` (código Python muerto): sin confirmar; comprobar con `git grep`.
10. Pendientes anteriores: `Remote*Repository`/`RemoteArtifactStore` (B5), `store` (B4), snapshots y Pre-Vote (B2), preguntas al profesor.
11. El commit `697f6fa` mezcla 13 archivos del entregable 3 bajo un mensaje de test.

## Archivos tocados
`internal/meta/{state,server,scheduler,liveness,worker_server,worker_settings}.go` y sus tests; `cmd/meta/main.go`; `internal/worker/*`; `cmd/worker/main.go`; `scripts/{smoke_worker.py,worker_logs.sh,cluster_fresh.sh,run_campaign_b3.sh,experiments/worker_experiments.py,bundle_bloque_4.sh}`; `docs/{WORKERS,EXPERIMENTOS_BLOQUE_3,FICHA_BLOQUE_3,RESUMEN_BLOQUE_3,DECISIONES,CONTEXTO_FASE2}.md`.

## Declaración de IA (aporte del Bloque 3)
Claude Sonnet 5.5 (asistente conversacional, sin modo agente): diseño de `WORKERS.md`, implementación del agente y del scheduler, tests, mutantes, arnés de experimentos y documentos de cierre. Verificación: tests con `-race` y semillas, mutantes manuales, campaña en clúster real con predicciones previas, revisión manual. Correcciones propias detectadas al medir: runner huérfano, `grep` con falso positivo, sondeo de un nodo congelado.
