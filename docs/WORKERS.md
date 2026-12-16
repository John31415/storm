# STORM — Diseño de workers, membresía y scheduling (Bloque 3)

Estado: **borrador para aprobar antes de escribir código** (15 dic 2026). Etiquetas: **[Hecho]** verificado en el código o en las medidas del Bloque 2; **[Decisión]** elegido aquí, con razón; **[Suposición]** sin verificar, con el punto donde se mide; **[Estimación]** cálculo a contrastar. Un número marcado `⟂` es provisional y se confirma en el entregable 5.

**Fuentes.** Código leído: `internal/meta/state.go` y `server.go` (commit `9a831b7`). No he visto `cmd/worker`, `internal/clock`, `internal/proto` ni `scripts/cluster_env.sh`; lo que dependa de ellos está marcado. Conferencias: m03 (Procesos), m04 (Comunicación I) y m07 (Coordinación II) son páginas-resumen; de ellas uso solo lo que listan:
- m04: deadlines y timeouts; identidad estable de solicitud; reintentos; idempotencia; supresión de duplicados; «un timeout no equivale a un fallo remoto»; «una respuesta ausente es incertidumbre».
- m07: elección de líder ≠ consenso; safety frente a liveness; quórums.
- m03: procesos y contenedores como dominios de fallo; sobrecarga e inanición en un nodo de servicio.

Los leases y los heartbeats no aparecen en esas páginas: son decisiones mías, justificadas abajo.

## 0. Decisiones que necesitan tu aprobación

| # | Decisión | Alternativa | Por qué la propongo |
|---|---|---|---|
| D-1 | La **vida del worker y de cada job viven en la memoria del líder**, no en el log. Por Raft solo pasan las transiciones: `register`, `assign`, `expire_worker`, `retire_worker`, `abandon` (y las ya existentes) | Cada heartbeat como comando Raft (`CONTEXTO` §4 dice «heartbeats + leases en Raft») | Un heartbeat por worker y segundo son 5 entradas/s, cada una con `fsync` (~6 ms [Hecho]), en un log **sin compactar** (snapshots recortados en el Bloque 2): ~18 000 entradas/hora. Coste de la propuesta: un líder nuevo no sabe cuándo fue el último latido, así que concede una **gracia de un lease completo** (§5) |
| D-2 | `started`, `commit` y `fail` comprueban **attempt e incarnation**; `assign` exige un worker `ALIVE` con esa incarnation | Solo attempt | PROTOCOLO §5 ya lo exige. Aviso honesto (§8): para *safety* basta el attempt; la incarnation evita que un zombi actúe entre una expiración falsa y la reasignación |
| D-3 | **1 slot por worker** (no 2) y el runner con `OPENBLAS_NUM_THREADS=OMP_NUM_THREADS=1` | 2 slots (como Ray) | El nodo tiene 2 CPU compartidas con `meta`, `store` y `api`. Con una cuota CFS agotada, todos los procesos del contenedor se congelan hasta el fin del periodo (RAFT.md §6.2, [Suposición]). Un slot deja una CPU al plano de control. Capacidad: 5 jobs concurrentes (Ray tenía 4) |

## 1. Qué hay y qué falta [Hecho]

- `State` ya tiene `assign{job_id, worker, from_attempt}` (CAS idempotente), `started`/`commit`/`fail` con fencing por `attempt`, y `CheckInvariants`. `Job` ya tiene `Attempt` y `Worker`.
- `GET /v1/workers` devuelve `[]` fijo (`server.go`). No hay membresía, ni incarnation, ni scheduler, ni rutas de PROTOCOLO §5.
- `Apply` no usa reloj: el `At` viaja en el comando. **Se mantiene**: los comandos nuevos también lo llevan, puesto por quien decide.

## 2. Qué se replica y qué no

| Estado | Dónde | Por qué |
|---|---|---|
| `workers[node_id] = {incarnation, addr, cpus, slots, status ALIVE\|DEAD, registered_at, dead_at}` | `State` (Raft) | Lo ve cualquier líder futuro y `GET /v1/workers` |
| `incarnations[node_id]` (contador) | `State` (Raft), **nunca se borra** | Ver §3, invariante W1 |
| `job.Worker`, `job.WorkerIncarnation`, `job.Attempt` | `State` (Raft) | Son el token de fencing |
| `lastSeen[node_id]`, `jobSeen[(job,attempt)]` | Solo memoria del líder (`Liveness`) | D-1: ruido de alta frecuencia, sin valor tras un cambio de líder |
| Cola de espera | Derivada del estado: jobs no terminales sin asignación válida | Sin estructura propia |

## 3. `incarnation`

- **Qué es.** Contador por `node_id`, asignado por `meta` al aplicar `register`: `inc = incarnations[node] + 1`. Distingue la instancia actual de un worker de una anterior del mismo nodo (m08/m05 de PROTOCOLO §1).
- **W1 (monotonía).** Nunca decrece ni se reutiliza, **tampoco tras `retire_worker`**: por eso el contador vive aparte y no se borra con la entrada. Si se borrara, un zombi con `inc=1` volvería a ser válido tras un retiro y un re-registro.
- **Idempotencia de `register`.** El agente genera un `nonce` por intento de arranque; mismo `(node_id, nonce)` devuelve la misma incarnation. Sin él, un `register` duplicado o retrasado (F9) subiría la incarnation de un worker vivo y mataría sus jobs. Campo aditivo respecto a PROTOCOLO §5.1.
- **Efecto del `register`.** Los jobs asignados a la incarnation anterior de ese nodo dejan de tener asignación válida. **No** los reasigna el comando (Apply no elige worker): lo hace el scheduler en su siguiente tick (§5).
- **Re-registro (H10).** Si un heartbeat recibe `409 stale_incarnation` o `409 worker_not_alive`, el agente mata todos sus runners y vuelve a registrarse.

## 4. Comandos nuevos en `internal/meta` y rutas

Todos deterministas: solo usan el comando y el estado. Un comando rechazado se confirma igual en el log (como hoy).

| Comando | Efecto y reglas |
|---|---|
| `register{node_id, addr, cpus, slots, nonce, at}` | Incarnation nueva (o la misma si el `nonce` coincide). Worker `ALIVE`. Devuelve la incarnation |
| `expire_worker{node_id, incarnation, at}` | **CAS sobre la incarnation.** `ALIVE`→`DEAD`. Incarnation menor que la actual ⇒ `stale_incarnation` (el worker ya se re-registró: no-op). Ya `DEAD` ⇒ `Existing` |
| `retire_worker{node_id, incarnation}` | Solo si está `DEAD` con esa incarnation: borra la entrada, **no el contador** |
| `assign{job_id, worker, worker_incarnation, from_attempt}` | Como hoy, y además: el worker debe estar `ALIVE` con esa incarnation, si no `worker_not_alive` / `stale_incarnation`. Guarda `job.WorkerIncarnation` |
| `abandon{job_id, attempt, error_code, error, at}` | Lo propone el **líder**, no un worker: `FAILED` con `worker_lost` o `max_attempts_exceeded`, solo si `attempt` es el actual. Existe porque `fail` exige identidad de worker |
| `started`, `commit`, `fail` | Añaden `node_id` e `incarnation`. Orden de comprobación: job existe ⇒ `attempt` ⇒ worker `ALIVE` con esa incarnation ⇒ estado |
| `create_job` | Añade `max_queue` (lo estampa el líder): si el id ya existe se devuelve el existente **antes** de mirar la cola; si no, y la cola de espera ≥ `max_queue` ⇒ `queue_full` |

Ruta por ruta:

| Ruta (PROTOCOLO §5) | Tipo | Notas |
|---|---|---|
| `POST /v1/workers/register` | Escritura Raft | Devuelve `{incarnation, heartbeat_ms, lease_ms}` con los valores del líder |
| `POST /v1/workers/heartbeat` | **`Read` (ReadIndex) + memoria del líder** | Una mayoría confirma al líder *después* de recibir el latido, así que un líder depuesto en minoría no puede renovar leases. Valida incarnation, actualiza `Liveness`, calcula `revoke` |
| `POST /v1/workers/claim` | `Read` | Devuelve las asignaciones vigentes de ese worker que el agente aún no conoce. Entregarlas dos veces es inocuo: el agente deduplica por `(job_id, attempt)` y `started` rechaza un attempt obsoleto |
| `POST /v1/jobs/{id}/started\|commit\|fail` | Escritura Raft | Los comandos de arriba |
| `GET /v1/workers` | `Read` | `hostname`=`node_id`, `status`, `cpus_total`. Sustituye al `[]` fijo |

`revoke` del heartbeat = jobs que el worker declara tener y que el estado ya no le atribuye (attempt superado, job terminal, incarnation distinta). El agente mata ese runner.

## 5. Scheduler y reconciliación (en el líder)

`Scheduler.Tick()` cada `sched_tick_ms`, con `clock.Clock` inyectado. No hace nada si `Read` devuelve `not_ready` (el líder aún no confirmó el no-op de su mandato). Cada tick, sobre una instantánea leída con `Read`:

1. **Gracia de líder nuevo.** Si el mandato cambió desde el último tick: `lastSeen[*] = now`, `jobSeen[*] = now`. Esto es lo que evita reasignar en falso tras una elección (§6).
2. **Expirar workers.** `ALIVE` con `now − lastSeen > lease_ms` ⇒ `expire_worker`.
3. **Retirar.** `DEAD` con `now − dead_at > retire_ms` ⇒ `retire_worker`.
4. **Expirar jobs.** Job con asignación válida cuyo `jobSeen` supera `lease_ms` (el worker sigue vivo pero no lo lista) ⇒ cuenta como sin asignación válida.
5. **Reasignar o abandonar.** Job no terminal sin asignación válida (`attempt = 0`, worker `DEAD`, incarnation distinta o lease del job vencido):
   - si `attempt ≥ max_attempts` ⇒ `abandon` (`worker_lost` si el último worker estaba `DEAD`, `max_attempts_exceeded` si no);
   - si no, elegir worker y proponer `assign{from_attempt = attempt}`.
6. **Política «menos carga primero».** Candidatos: `ALIVE` con `carga < slots`. Carga = jobs no terminales con asignación válida a él. Gana la menor carga; empate por `node_id`. En una reasignación se excluye el worker anterior si hay otro candidato. Sin candidato, el job espera.

**Los reintentos solo se gastan por pérdida de infraestructura** (lease vencido, worker muerto o reiniciado). `training_error` y `runner_crashed` llegan por `fail` y son terminales: reintentar un error determinista solo malgasta slots.

Cada propuesta es un CAS (`from_attempt`, incarnation): un tick duplicado, un líder viejo o un reintento son inocuos. Máximo `sched_batch = 8` propuestas por tick.

## 6. Parámetros y su justificación

Medidas del Bloque 2 [Hecho]: elección de `meta` con un fallo: mediana 0,64–0,66 s; con dos fallos: p95 1,755 s (n = 5); cota de RAFT.md §6: < 2,2 s; `fsync` 6 ms; abdicación del líder aislado: máx 0,91 s.

| Parámetro | Valor | Variable |
|---|---|---|
| `heartbeat_ms` | **1000** ⟂ | `STORM_WORKER_HEARTBEAT_MS` |
| Timeout de la petición del agente | **1000** ⟂ | `STORM_WORKER_RPC_TIMEOUT_MS` |
| `claim_poll_ms` (solo con slot libre) | **500** ⟂ | `STORM_WORKER_CLAIM_MS` |
| Autoexpiración en el worker (`worker_self_ms`) | **5000** ⟂ | `STORM_WORKER_SELF_LEASE_MS` |
| `lease_ms` en el líder | **7000** ⟂ | `STORM_META_LEASE_MS` |
| `sched_tick_ms` | **200** ⟂ | `STORM_META_SCHED_TICK_MS` |
| `max_attempts` | **3** ⟂ | `STORM_META_MAX_ATTEMPTS` |
| `retire_ms` | **300 000** ⟂ | `STORM_META_RETIRE_MS` |
| `max_queue` | **16** ⟂ | `STORM_META_MAX_QUEUE` |
| `slots` por worker | **1** ⟂ | `STORM_WORKER_SLOTS` |

**Todas las réplicas de `meta` deben arrancar con los mismos valores** (los entrega `cluster_env.sh`): quien lidera impone `lease_ms` y `max_queue` y los entrega al agente en `register`.

**`worker_self_ms` y `lease_ms` [Decisión, números de arriba; sin medir en Docker].**
- *Peor hueco sin ack que debe tolerar un worker sano:* elección 2,2 s + hasta 1 s hasta el siguiente intento + 1 s de un intento contra un líder congelado antes de probar otro endpoint = **4,2 s** ⇒ `worker_self_ms = 5000` (margen 0,8 s). Con menos, una elección mataría un entrenamiento de 50 s sin motivo.
- *El líder debe expirar siempre después de que el worker se autoexpire:* el worker mide desde el instante de **envío** del último latido con ack; el líder, desde la **recepción** (≥ envío). `lease_ms = worker_self_ms + 2000 = 7000`; el margen de 2 s cubre pausas del agente y el retraso de recepción. Es un margen de tolerancia a pausas, no una cota de deriva de reloj medida.
- *Tolera una elección sin reasignar en falso (la condición del bloque).* Estructuralmente, no inflando el lease: un líder nuevo reinicia `lastSeen` a `now` (paso 1), así que el tiempo de elección **no cuenta**. Falsaría esto: un test con un `meta` líder caído y workers sanos donde se observe algún `expire_worker` en la ventana de gracia.
- *Latidos por lease:* 7 ⇒ se pueden perder 6 seguidos antes de sospechar (RAFT usa 5).
- *Coste:* un worker realmente muerto se detecta en 6,0–7,2 s (Ray: 29,4 s, E1); si además cae el líder, en elección + 7 s ≈ 8–9 s.

**`max_attempts = 3` [Decisión].** Con dos fallos simultáneos de workers, un job puede asignarse a A (muere), luego a B (también muerto y aún no detectado) y por fin a C: 3 attempts bastan para completar bajo el doble fallo. Un tercer fallo no está cubierto (§12).

**`retire_ms = 300 s` [Decisión].** La membresía es estática y está indexada por `node_id`, así que las entradas muertas **no pueden acumularse** (máximo 5; esa acumulación era H8 en Ray). El retiro es limpieza: 300 s mantiene visible un `DEAD` durante cualquier medida de la campaña (≤ 1 min por prueba) y lo borra en una sesión de trabajo.

**`max_queue = 16` [Decisión + Estimación].** `slots_totales × espera_tolerada / duración_media`. Slots: 5. Espera tolerada: 120 s (elegida; no hay requisito). Duración media: 29,2 s (E0) a 34,7 s (E3, ejecución media) para `tfidf_logreg`, ~50 s para `mlp` ⇒ entre 12 y 17 ⇒ **16**. Con dos workers caídos quedan 3 slots y la espera máxima sube a ~3 min: declarado. F16 lo contrasta.

**Carga de control [Estimación, a medir].** 5 latidos/s + hasta 10 claims/s = 15 `ReadIndex`/s, cada uno ~4 mensajes de ida: ≈ 60 msg/s, del orden de los 40 msg/s de latidos de Raft.

## 7. Un timeout es sospecha, no prueba

- m04: una respuesta ausente es incertidumbre. Aquí: `now − lastSeen > lease_ms` ⇒ `expire_worker`, y ese comando **no destruye nada irrecuperable**: marca `DEAD`, y el worker, si estaba vivo, lo descubre en su siguiente latido y se re-registra.
- **Coste de una sospecha falsa = trabajo repetido, nunca corrupción.** Si un worker vivo es expirado: sus jobs se reasignan con `attempt+1`; el attempt viejo, si termina, recibe `409 stale_attempt` y su artefacto en `models/{job}/{attempt_viejo}/` queda huérfano para el reconciliador (Bloque 4).
- **Dos señales distintas (H3).** Vida del worker (`lastSeen`) y vida del job (`jobSeen`): un job puede perder su lease sin que el worker se declare `DEAD`.
- **Límite honesto.** La detección es solo por timeout: un agente que muere no avisa a nadie, así que ver el fallo de un job cuesta ~7 s (Ray lo propagaba en 0,16 s, E1) a cambio de que ahora **se reintenta solo** (Ray: `max_retries=0`).

## 8. Agente `worker` (Go) y fronteras provisionales

Paquete `internal/worker` (lógica, con reloj inyectado e interfaces) + `cmd/worker` (cableado).

```go
type Runner interface{ Run(ctx context.Context, in RunnerInput) (RunnerOutput, error) } // real: os/exec; test: falso
type ArtifactSink interface{ Put(ctx context.Context, key, localPath string) (ArtifactRef, error) }
type DatasetSource interface{ Materialize(ctx context.Context, d DatasetRef) (relPath string, err error) }
```

Ciclo: `register` → bucle de heartbeat (envía `running`, procesa `revoke`) → bucle de claim (solo con slot libre) → por assignment: `started` → runner → `Put` → `commit`/`fail`. Todo se identifica por `(job_id, attempt)`.

- **Autoexpiración.** Si pasan `worker_self_ms` desde el último latido con ack, el agente mata todos los runners (`SIGKILL` al grupo) y vuelve a registrarse. También los mata ante `revoke`.
- **`started` primero.** Si `started` devuelve `stale_attempt` el agente descarta la asignación sin ejecutar nada.
- **Errores de `commit`.** `409 stale_attempt/stale_incarnation` ⇒ descartar (el artefacto queda huérfano). Resultado desconocido (`no_quorum`, timeout) ⇒ reintentar **el mismo** commit, idempotente por `(job, attempt, checksum)` [Hecho en `State.commit`]. Un `fail` repetido con el mismo código también es idempotente [Hecho].
- **Provisional (`store` no existe, declarado).**
  - `ArtifactSink` local: escribe en `STORM_ARTIFACTS_ROOT` **del propio nodo** y reporta `replicas=[node_id]`. **No es durable ante la pérdida de ese nodo**, y los otros nodos no pueden leerlo, así que el serving entre nodos queda para el Bloque 5. Es un incumplimiento declarado de RF=3 hasta el Bloque 4; `meta` no lo verifica (PROTOCOLO §5.5).
  - `DatasetSource` local: lee `path` bajo `STORM_DATASETS_ROOT`. Por eso propongo añadir `path` al `dataset` de la respuesta de `claim` (PROTOCOLO §5.3 solo trae `blob_key`; cambio aditivo). **[Suposición]** Los nodos ven `datasets/`: se confirma con `cluster_env.sh` (pendiente de leer).
- **Runner.** `python -m storm.worker.run` por stdin/stdout (PROTOCOLO §7), con `OPENBLAS_NUM_THREADS=1`, `OMP_NUM_THREADS=1`. **[Suposición]** `run.py` no fija hilos de BLAS por su cuenta; lo reviso al implementar el agente.

## 9. Invariantes y qué test los falsaría

| # | Invariante | Dónde | Test (a escribir antes que la lógica) | Mutante que debe fallar |
|---|---|---|---|---|
| W1 | `incarnation` de un `node_id` crece estrictamente y nunca se reutiliza, ni tras `retire` | `register` + contador aparte | `TestIncarnationSurvivesRetire`, propiedad con registros/expiraciones/retiros aleatorios | Borrar el contador en `retire_worker` |
| W2 | Solo el `attempt` actual **y** la incarnation `ALIVE` del worker asignado mutan el job | `started/commit/fail` | `TestCommitFromStaleIncarnationRejected`, `TestCommitFromDeadWorkerSameIncarnationRejected`, port de `stale_attempt` | Quitar la comprobación de incarnation: **solo falla el test de zombi; la propiedad de safety (§10, W5) sigue verde**, porque la protege el attempt. Se declara |
| W3 | Nunca se asigna un job a un worker `DEAD` o de otra incarnation | `assign` (CAS) | `TestAssignToExpiredWorkerRejected` (expire y assign en ambos órdenes) | Quitar la comprobación de `ALIVE` |
| W4 | Un job no supera `max_attempts` asignaciones; al agotarlas queda `FAILED` | Scheduler + `abandon` | `TestSchedulerStopsAtMaxAttempts` | Omitir el tope |
| W5 | Un job tiene a lo sumo un modelo, aunque haya zombis y reasignaciones | `commit` (existente) | `TestFalseExpiryCostsOnlyRework`: expiraciones falsas y commits viejos al azar, 50 semillas, `CheckInvariants` en cada paso | Contar un commit de attempt viejo |
| W6 | La cola de espera no supera `max_queue` al admitir; reintentar un `create_job` existente no consume cola | `create_job` | `TestCreateJobQueueFull`, `TestCreateJobRetryWhenQueueFullReturnsExisting` | Comprobar la cola antes de buscar el id |
| W7 | Tras una elección no se expira ningún worker sano | `Scheduler.Tick` paso 1 | `TestNewLeaderGivesGraceToAllWorkers`, `TestLeaderCrashDoesNotExpireHealthyWorkers` | Quitar el reinicio de `lastSeen` |
| W8 | Misma historia de comandos ⇒ mismo estado en 5 réplicas | `State.Apply` | Extender `TestStateMachineDeterministic` con workers | Usar un mapa sin ordenar o un reloj dentro de `Apply` |
| W9 | Política «menos carga primero», empate por `node_id`, sin pasar de `slots` | Scheduler | `TestSchedulerLeastLoadedFirst`, `TestSchedulerRespectsSlots` | Invertir el criterio |
| W10 | Un worker no ejecuta tras perder el lease propio ni tras `revoke` | Agente | `TestAgentKillsRunnerAfterSelfLeaseExpires`, `TestAgentKillsRunnerOnRevoke`, `TestZombieAgentReRegistersOn409` (reloj manual) | Quitar la autoexpiración |

`CheckInvariants` se amplía: un job `PENDING|RUNNING` con `attempt ≥ 1` tiene `Worker` y `WorkerIncarnation ≥ 1`; ninguna incarnation de job ni de worker supera el contador; `attempt ≤ max_attempts` en las pruebas.

## 10. Predicciones (escritas el 15 dic, antes de cualquier código)

Instante del kill tomado **dentro** del contenedor (lección del Bloque 2). Las no evaluables se declaran, no se borran.

| # | Escenario | Predicción |
|---|---|---|
| P1 | F1 sobre un worker con un `mlp` en curso (kill del proceso `worker`; el grupo de procesos arrastra al runner) | `kill`→`attempt 2` asignado: **mediana 6,8 s**, rango 6,0–7,6 s. `kill`→`started` del attempt 2: mediana 7,4 s, máx < 9 s. El job termina `SUCCEEDED` con `attempt = 2`, **un solo modelo**, `started_at` del primer inicio |
| P2 | F2 (kill + `start-worker`) | La incarnation sube exactamente +1. Si el reinicio tarda menos que `lease_ms`, el job se reasigna antes de que venza el lease: `register`→`assign` ≤ 0,6 s. Un runner huérfano (si sobrevive) no produce modelo |
| P3 | F3 congelado > 7 s sobre un worker con job | Expira y el job va a otro worker. Al descongelar, el zombi recibe `409` en su siguiente latido y mata su runner en ≤ 1 s. **0 modelos duplicados**; todo commit del zombi, si llega, se rechaza |
| P4 | F16: 8 `tfidf_logreg` en ráfaga | Los 5 primeros caen en **5 workers distintos** (1 cada uno); reparto final {2,2,2,1,1}; lote completo **58–75 s** (Ray, 4 slots: 78,2 s en E3); 3 jobs esperan una segunda oleada |
| P5 | F16: 30 jobs en < 1 s | Se aceptan entre 16 y 22; el resto `queue_full` → 503 `submission_failed` sin crear job. No es exacto: depende de cuántos asignó el tick antes de que acabe la ráfaga |
| P6 | Durante F16 (60 s con 5 entrenamientos) | **0 elecciones espontáneas** de `meta` (con 1 slot queda una CPU libre). Si hay ≥ 1: reabrir D-3 y `ElectionMin` |
| P7 | Líder `meta` + worker con job caídos a la vez (el par más peligroso, CONTEXTO §5) | `attempt 2` asignado a los ≈ 7,5–9 s del kill (elección + gracia + lease). Sin pérdidas ni duplicados |
| P8 | Una elección de `meta` con workers sanos (F1 sobre el líder) | **0** `expire_worker` en los 15 s siguientes; ningún job pierde su attempt |

**Qué falsaría la tabla de §6:** P1 con mediana fuera de 5,5–8,0 s (rehacer `lease_ms`); cualquier `expire_worker` de un worker sano en P8 (la gracia no funciona); ≥ 1 elección en P6.

## 11. Cambios a `docs/PROTOCOLO.md` que implica este bloque

| Cambio | Razón |
|---|---|
| `register` añade `slots` y `nonce` (aditivos) | Capacidad por worker e idempotencia (§3) |
| `claim` → `dataset.path` (aditivo, provisional hasta el Bloque 4) | No hay `store` (§8) |
| Códigos internos `worker_not_alive` (409) y `queue_full` (503) | Distinguir worker muerto de incarnation vieja, y cola llena |
| Comando interno `abandon` (sin ruta HTTP) | Abandono por el líder (§4) |
| `worker_lost` / `max_attempts_exceeded` con el criterio de §5 | PROTOCOLO §8 los define de forma solapada |
| `queue_full` se traduce en la API Python a 503 `submission_failed` sin job | No cambia el contrato v1 |
| `heartbeat` y `claim` son lecturas, no escrituras | D-1 |

## 12. Riesgos y deudas declaradas

- **Plazo:** 4 días para 6 entregables. Orden previsto: entregables 1–2 el 15–16, 3–4 el 17, campaña el 18, cierre el 19. Si el agente se retrasa, F16 se reduce a una tanda.
- **Tests existentes:** `assign/started/commit/fail` cambian de firma (D-2). Hay que actualizar `state_test`, `contract_test`, `property_test` y `http_cluster_test` con un helper `registerWorker`. Lo cuantifico con `git grep` antes de empezar el entregable 2.
- **`FakeCluster` (Python)** **no** se amplía en este bloque: las pruebas Go pasan a ser la especificación de workers. Divergencia declarada.
- **No durable ante pérdida de nodo** hasta el Bloque 4 (`ArtifactSink` local).
- **Tercer fallo:** con 3 workers caídos no hay capacidad suficiente; los jobs esperan, no se pierden.
- **`meta` y entrenamiento comparten nodo:** P6 lo contrasta; la cuota CFS puede congelar `meta` hasta 100 ms por periodo aunque se use un solo slot [Suposición].

## 13. Secuencia de commits

1. `docs: add worker membership and scheduling design`
2. `test(meta): worker membership and fencing tests (failing)`
3. `feat(meta): register, expire, retire and incarnation`
4. `feat(meta): identity checks on assign, started, commit, fail; abandon`
5. `feat(meta): queue bound on create_job`
6. `feat(meta): scheduler, liveness and leader grace`
7. `feat(meta): worker routes of PROTOCOLO §5`
8. `feat(worker): agent with injected clock, runner, sinks`
9. `docs: block 3 cluster experiments`
