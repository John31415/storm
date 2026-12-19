# STORM — Ficha de defensa del Bloque 3 (workers, leases, scheduling)

## Garantías, dónde viven y cómo se falsarían
| # | Garantía | Dónde | Invariante | Cómo se falsaría |
|---|---|---|---|---|
| W1 | La `incarnation` de un `node_id` solo crece, tampoco tras retirarlo | `register` (comando Raft) + contador aparte | `inc(n)` estrictamente creciente | `TestIncarnationSurvivesRetire`; mutante: reutilizar el contador al retirar |
| W2 | Solo el `attempt` actual **y** la incarnation `ALIVE` del worker asignado mutan el job | `started`/`commit`/`fail` en `State.Apply` | fencing por `(attempt, incarnation)` | `TestCommitFromStaleIncarnationRejected`; en el clúster: P3 y P7 dejan 1 modelo por job |
| W3 | Nunca se asigna a un worker `DEAD` o de otra incarnation | `assign` (CAS por `from_attempt`) | asignación ⇒ `ALIVE` con esa incarnation | `TestAssignToExpiredWorkerRejected` |
| W4 | Un job no pasa de `max_attempts` | scheduler + `abandon` | `attempt ≤ 3` | `TestSchedulerStopsAtMaxAttempts` (no ejercitado en el clúster) |
| W5 | A lo sumo un modelo por job, aunque haya zombis | `commit` (un solo comando Raft) | job `SUCCEEDED` ⇔ modelo + artefacto | `TestFalseExpiryCostsOnlyRework`; campaña: 20/20 jobs con 1 modelo |
| W6 | La cola no supera `max_queue`; reintentar un `create_job` existente no consume | `create_job` | `Waiting() ≤ 16` al admitir | `TestCreateJobQueueFull`; P5: 16 aceptados, 14 `queue_full` |
| W7 | Tras una elección no se expira a ningún worker sano | `Scheduler.Tick` paso 1 | `lastSeen := now` en el líder nuevo | `TestNewLeaderGivesGraceToAllWorkers`; P8 |
| W9 | «Menos carga primero», empate por `node_id`, sin pasar de `slots` | scheduler | orden determinista | `TestSchedulerLeastLoadedFirst`; P4 |
| W10 | Un worker no ejecuta tras perder su lease ni tras `revoke`; un runner matado no reporta | `Agent.Tick` (autoexpiración), `report`, `ExecRunner` | `worker_self_ms (5 s) < lease_ms (7 s)`; medido desde el envío del latido | `TestAgentKillsRunnerAfterSelfLeaseExpires`, `…OnRevoke`; mutantes M1–M4 y M3b detectados; P3: `runner_killed` a +57–66 ms |
| — | El runner muere con el agente | `ExecRunner` (`Pdeathsig`) | sin hijo directo huérfano | `TestRunnerDiesWhenAgentIsKilled`; sin `Pdeathsig` falla. P1: [0,0,0,0,0]; control positivo OK (1 con un `mlp` en curso) |

## Predicción ante cada fallo (medida en el clúster real)
| Fallo | Qué ocurre | Cifra medida |
|---|---|---|
| `kill -9` del proceso `worker` con un `mlp` | Lease expira; el job pasa a otro worker con `attempt 2`; el runner muere con el agente | kill→`attempt 2` mediana 6,27 s (6,26–6,38; n=5) y 6,73 s en la serie previa |
| Kill y arranque del `worker` a los 2 s | Re-registro con `incarnation+1`; el job se reasigna antes del lease | `register`→`assign` mediana 0,12 s; incarnation 1→2→3→4 |
| Nodo congelado 12 s (`docker pause`) | Va a otro worker; al descongelar el zombi se autoexpira y se re-registra | pausa→`attempt 2` mediana 6,92 s; `runner_killed` a +57–66 ms; 1 modelo |
| Líder de `meta` + worker con el job, a la vez | Elección de `meta` más lease; el job termina | kill→`attempt 2` mediana 7,85 s (7,81–8,02); 1 modelo |
| Líder de `meta` con workers sanos | La gracia evita expirar a nadie | 5 workers `ALIVE`, `attempt=1` a los 15 s |
| 30 jobs en < 1 s | Cola acotada: 503 `queue_full` | 16 aceptados, 14 rechazados |
| Tercer fallo | **No cubierto** | — |

## Preguntas que el profesor puede hacer
- **¿Por qué `self=5 s` y `lease=7 s`?** Para que el agente deje de ejecutar antes de que el líder pueda reasignar. 5 s = peor hueco sin ack tolerable (elección 2,2 s + intento 1 s + RPC 1 s = 4,2 s, margen 0,8 s); el líder cuenta desde la recepción (≥ envío) y añade 2 s de margen.
- **¿Qué pasa si el worker no está muerto sino lento?** Se expira, el job se repite con `attempt+1` y el viejo, si termina, recibe 409 o ya se había autoneutralizado: coste = trabajo repetido, no corrupción.
- **¿Por qué P3 no llega al 409?** Porque `self < lease`: el congelado se mata solo antes. El 409 queda como segunda línea.
- **¿Qué decisión de IA rechazaste o corregiste?** El primer test de mi `ExecRunner` medía un nieto y no el hijo directo; `Pdeathsig` solo alcanza al hijo directo. Se ajustó el test y se declaró el límite. También: un «huérfano = 2» del arnés era un falso positivo del propio `grep`.
- **¿Qué no está cubierto?** Tercer fallo, `retire_ms` y `max_attempts` agotado en el clúster, artefactos replicados (provisional), nietos del runner, F4/F3-delay sobre workers.
