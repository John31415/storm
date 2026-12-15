# STORM — Ficha de defensa del Bloque 2 (`meta`: Raft)

## Garantías, dónde viven y cómo se falsarían
| Garantía | Dónde | Invariante | Cómo se falsaría |
|---|---|---|---|
| A lo sumo un líder por mandato (R1) | `handleVote` + `votedFor`/`currentTerm` persistidos con `fsync` antes de responder | Mapa `mandato → líder` sin segundo id | Responder el voto antes de `Save`; test `TestSingleLeaderPerTerm`, `TestVoteSurvivesRestart` |
| Un líder tiene todo lo confirmado | Comprobación `upToDate` en `handleVote` | Voto solo si el log del candidato está al día | Mutante M5 (sin comprobar): lo caza la aserción de `handleAppend` |
| Solo se confirma por mayoría y solo con entradas del mandato actual | Commit por conteo en el líder | 3 de 5; figura 8 | `TestOnlyCurrentTermEntriesCommittedByCount`, `TestIsolatedLeaderCannotCommit` |
| Un modelo reconocido tiene job `SUCCEEDED` y artefacto registrado | `Commit` es UN comando de `State.Apply` | modelo ⇒ job SUCCEEDED ∧ artefacto | Matar al líder durante `commit`; `TestReplicatedJobLifecycleExactlyOnceAcrossLeaderCrashes`, `CheckInvariants` |
| Un attempt obsoleto no pisa al actual | Fencing en `Commit`/`Fail`/`Started` | solo el `attempt` actual muta | `TestStaleAttemptCannotCommitAndLeavesNoModel` |
| Un solo modelo activo por nombre | `commit` y `setActive` | ≤ 1 activo por nombre | `TestModelNamesAreIndependent`, `CheckInvariants` tras cada comando |
| Envío idempotente | `createJob` por `job_id` | mismo id ⇒ un job; cuerpo distinto ⇒ conflicto | Reintentar tras perder la respuesta; «exactamente una vez» en la campaña |
| Lectura linealizable | `Node.Read` (ReadIndex) | una mayoría reconoce al líder tras empezar la lectura | `TestReadIndexRejectsStaleHeartbeatAck` |
| La minoría no confirma | CheckQuorum + commit por mayoría | 0 acks de la minoría | F6: 0 acks, 0 ids en el estado (10/10) |

## Predicción ante cada fallo (medida en el clúster real, serie corregida)
| Fallo | Qué ocurre | Cifra medida |
|---|---|---|
| Cae el líder (proceso) | Elección entre 4; el cliente reintenta el mismo id | Nuevo líder mediana 0,64–0,66 s; 1 elección en 11/12 |
| Caen 2 `meta` (procesos, nodos o mixto) | 3 votantes; la elección exige los 3 votos | Mediana 0,61–0,86 s; 13/15 con 1 elección; 0 pérdidas |
| Cae un tercero | Sin mayoría: 503 `no_quorum`; recupera al volver alguno | Test `TestHTTPClusterWithoutQuorumRejectsWritesAndRecovers` (no medido en Docker) |
| Líder aislado (F5) | Abdica por CheckQuorum; la mayoría elige otro | Abdica mediana 0,54 s, máx 0,91 s |
| Seguidor aislado (F5) | Sube su mandato; al volver puede deponer al líder | Hueco ≈ 0,67 s |
| Partición 2\|3 (F6) | CP: la mayoría sigue, la minoría rechaza | 0 acks de la minoría |
| Reinicio de una réplica | Reabre el WAL, vuelve de seguidor | Puesta al día 0,01–0,6 s |

## Preguntas que el profesor puede hacer
- **¿Por qué 500–1000 ms?** `RPC 300 < ElectionMin`; 4 temporizadores uniformes dan ≈ 580 ms; con `fsync` de 6 ms la ronda de voto dura ≈ 30–40 ms. El 13 % de elecciones dobles viene de que esa ventana es 6–8 % del rango.
- **¿Por qué `fsync` antes de responder el voto?** Si no, un reinicio podría votar dos veces en un mandato (R1).
- **¿Por qué CP?** Aceptar escrituras en la minoría obligaría a reconciliar divergencias de jobs y modelos.
- **¿Qué no está cubierto?** Snapshots, Pre-Vote, un tercer fallo en Docker, fallo de disco, un solo host.
- **¿Qué decisión de IA rechazaste?** Un parche propuesto de «temporizador obsoleto» no existía: el código ya comprobaba la generación dentro del cerrojo; se descartó con evidencia.
