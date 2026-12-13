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