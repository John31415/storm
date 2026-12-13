# STORM — Mutantes manuales del núcleo Raft (Bloque 2)

Método: se aplica **un** cambio a `internal/raft/node.go`, se ejecuta `go test -short -failfast ./internal/raft/` y se anota qué test falla. Un mutante que sobrevive indica un test que falta. Verificado en el sandbox (Go 1.22.2) el 12 dic 2026; el original se restauró y se comprobó byte a byte tras cada mutante.

| # | Mutante (regla que rompe) | Invariante o garantía | Lo detecta | Observación |
|---|---|---|---|---|
| M1 | Enviar la concesión de voto **antes** de persistir | persistir antes de responder (RAFT.md §4) | `TestPersistBeforeRespondUnit`; en clúster, la comprobación `persistir-antes` de `raftsim` | |
| M2 | Truncar siempre, sin comprobar conflicto real | un duplicado no trunca (§7.3) | `TestDuplicateAppendDoesNotTruncate` | |
| M3 | Confirmar por conteo entradas de mandatos anteriores | R4 / figura 8 (§7) | `TestOnlyCurrentTermEntriesCommittedByCount` | |
| M4 | `commitIndex = min(LeaderCommit, len(log))` en vez de la última entrada **nueva** | §7.5 | `TestCommitIndexUsesLastNewEntry` | |
| M5 | Votar sin comprobar que el log del candidato esté al día | R4 Leader Completeness | `TestSingleLeaderPerTerm` (semilla 1) | Lo detecta la **aserción defensiva** de `handleAppend` (un líder con log incompleto pide truncar una entrada confirmada ⇒ `panic`), antes que el comprobador R4 |
| M6 | ReadIndex acepta acks de latidos anteriores a la lectura | lectura linealizable (§8) | `TestReadIndexRejectsStaleHeartbeatAck` | |
| M7 | No marcar `votedFor` como pendiente de persistir | R1 Election Safety | `TestVoteSurvivesRestart` | **Sobrevivió** a la primera versión del test: el voto se guardaba junto con el cambio de mandato. Se corrigió el test (adopta el mandato antes de votar) |
| M8 | Sin CheckQuorum | líder aislado abdica (§8) | `TestIsolatedLeaderCannotCommit` | |
| M9 | Contar la copia del líder antes de persistir | R5 / persistir antes de contar (§4) | `TestLeaderDoesNotCountUnpersistedEntry` | **Sobrevivió** en un clúster de 5: persistir y contar ocurren en el mismo evento atómico, y los demás aportan su match después. Equivalente a nivel de clúster; solo lo distingue un fallo de disco en un nodo único (quórum 1). Se añadió ese test |

## Límites honestos

- **Defecto de arnés encontrado al hacer esto.** Al detectar una violación dentro de un evento de un nodo (`checkSend`, `onApply`), el volcado llamaba a `Inspect()` sobre ese mismo nodo con su cerrojo tomado ⇒ autobloqueo. Corregido con `violationInNode`; verificado con M1 en los tests de clúster.
- Nueve mutantes no agotan los fallos posibles: cubren las reglas que el diseño marca como finas, no todas las líneas.
- Pendiente de mutar cuando exista: el transporte HTTP.


## WAL (`internal/raft/wal.go`), verificado el 12 dic 2026

Se ejecutó `go test -run WAL ./internal/raft/` tras cada cambio; el original se restauró y se comprobó byte a byte.

| # | Mutante | Lo detecta |
|---|---|---|
| W1 | Cualquier `pcrc` malo se toma por cola rota | `TestWALBitFlipBeforeLastRecordRefusesToStart` |
| W2 | Un `len` dañado (`hcrc` malo) se toma por cola rota | `TestWALBitFlipBeforeLastRecordRefusesToStart`, `TestWALLastRecordDamage`, `TestWALZeroAndGarbageTail` |
| W3 | `Save` no escribe el registro de truncado | `TestWALRoundTripAndTruncate`, `TestChaosWithFileWAL` |
| W4 | `replay` no exige índices contiguos | `TestWALReplayRejectsStructuralDamage` |
| W5 | No se trunca el fichero al descartar la cola | `TestWALTornTailEveryCut` |
| W6 | No se comprueba el conjunto de pares | `TestWALRefusesDifferentPeerSetOrNode` |
| W7 | `Save` no valida que el mandato no baje | `TestWALSaveRejectsBadArgumentsWithoutTouchingTheFile` |

**No mutables con tests de proceso (límite declarado):** quitar el `fsync` de `Save` o el `fsync` del directorio al crear el fichero. Ver RAFT.md §5.


## Máquina de estados (`internal/meta/state.go`), verificado el 12 dic 2026

Se ejecuta `go test ./internal/meta/` completo (sin `-failfast`, para ver **todos** los tests que lo detectan) y se restaura el original tras cada mutante.

| # | Mutante | Lo detectan |
|---|---|---|
| X1 | `commit` no comprueba el `attempt` (fencing) | `TestStaleAttemptCannotCommitAndLeavesNoModel`, `TestStartedWithAttemptZeroIsStale`, `TestStateMachineProperties` |
| X2 | Commit idempotente comparando solo la clave, no el checksum | `TestCommitWithDifferentArtifactAfterSuccessIsRejected` |
| X3 | `create_job`: mismo id con cualquier cuerpo = el mismo job | `TestCreateJobIsIdempotentBySameBodyAndConflictsOnDifferentBody` |
| X4 | `assign` sin compare-and-set | `TestStateMachineProperties` |
| X5 | `assign` sin rama idempotente (el reintento salta un attempt) | `TestReplicatedJobLifecycleExactlyOnceAcrossLeaderCrashes` |
| X6 | `attempt = 0` se acepta como válido | `TestStartedWithAttemptZeroIsStale`, `TestStateMachineProperties` |
| X7 | `set_active` no mueve el puntero | `TestSetActiveRollbackAndUnknownModel` |
| X8 | Versión del modelo global en vez de por nombre | `TestModelNamesAreIndependent`, `TestStateMachineProperties` |
| X9 | `model_id` con azar (no determinista) | `TestCommitMarksJobAndCreatesActiveModelTogether`, `TestModelIDForIsAStableUUID`, `TestReplicatedJobLifecycleExactlyOnceAcrossLeaderCrashes`, `TestStateMachineProperties` |
| X10 | `fail` no es idempotente | `TestFailAndStartedAreIdempotent` (solo este: un duplicado rechazado no cambia el estado, así que P3 no lo ve) |
| X11 | `fail` permitido sobre un job `SUCCEEDED` | `TestStateMachineProperties`, `TestSucceededJobCannotFail` (este último se añadió porque al principio **solo** lo detectaba la propiedad) |
| X12 | `commit` no marca el job con su modelo (I3) | 11 tests, entre ellos `TestStateMachineProperties` y el test replicado |
| X13 | Un comando rechazado deja efecto (`started` mueve a RUNNING antes de validar el attempt) | `TestStartedWithAttemptZeroIsStale`, `TestStateMachineProperties` |
| X14 | `started` sobrescribe `started_at` en un reintento | `TestFailAndStartedAreIdempotent`, `TestReassignedRunningJobStaysRunningAndKeepsFirstStart` |

**Defectos de los propios tests que se encontraron al hacer esto:**
- El generador aleatorio de la primera versión casi solo producía rechazos (22 jobs en `SUCCEEDED` en 40 secuencias). Un resguardo del test lo detectó (falla si no se llega a estados profundos); se rehízo el generador (ahora 188 jobs en `SUCCEEDED`, 5 270 comandos aceptados frente a 4 730 rechazados).
- La primera versión del test replicado producía una sola entrada duplicada en los logs (casi vacío). Se ajustó la ventana del fallo (matar al líder 0–4 ms después de proponer); ahora 71 líderes caídos y 20 duplicados confirmados, y el test **falla** si no se produce ninguno.


## Capa HTTP y transporte (`internal/meta/server.go`, `internal/raft/raftnet`), verificado el 12 dic 2026

`go test -short ./internal/meta/ ./internal/raft/raftnet/`, un mutante cada vez, original restaurado y comprobado byte a byte.

| # | Mutante | Lo detectan |
|---|---|---|
| S1 | `not_leader` sin pista de líder | `TestNotLeaderCarriesLeaderHintOnWritesAndReads`, `TestHTTPClusterRedirectsToLeaderAndIsIdempotent` |
| S2 | Un reintento idempotente responde 201 en vez de 200 | `TestDatasetAndJobContractOverHTTP`, `TestHTTPClusterRedirectsToLeaderAndIsIdempotent` |
| S3 | No declara `outcome: unknown` en escrituras | `TestUnknownOutcomeIsDeclaredOnlyForWrites` |
| S4 | Las lecturas se sirven siempre sin ReadIndex | 5 tests, entre ellos `TestHTTPClusterWithoutQuorumRejectsWritesAndRecovers` (una réplica sin mayoría sirvió una lectura) |
| S5 | Las rutas exigen el rol `node` en vez de `client` | 12 tests |
| S6 | Un error de la máquina de estados se responde como éxito | `TestDatasetAndJobContractOverHTTP`, `TestModelsListActivateAndEmptyArrays`, `TestHTTPClusterRedirectsToLeaderAndIsIdempotent` |
| S7 | El manejador de Raft acepta cualquier emisor | `TestHandlerRejectsBadAuthUnknownSenderAndBadBodies` |
| S8 | `Send` bloquea con la cola llena | `TestSendNeverBlocksAndDropsOldestWhenPeerIsDown` |
| S9 | Una lectura sin mayoría nunca da `not_leader` | 5 tests |
| S10 | No se valida `size_bytes` negativo | `TestRequestValidation` |

**Defectos encontrados al hacer esto:**
- `cmd/meta` leía los temporizadores con `os.Getenv` y `config.Load` con el `getenv` de `service.Run`: dos fuentes distintas, y el test de arranque con ajustes inválidos pasaba sin querer. Corregido con `service.Deps.Getenv`.
- La primera versión del test «sin mayoría» afirmaba que ninguna escritura rechazada podía aparecer después; era falso para `no_quorum` (resultado desconocido, RAFT.md §11). Reescrito distinguiendo `not_leader` (jamás aparece) de `no_quorum` (puede aparecer, una vez).