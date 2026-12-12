# Ficha de defensa — Bloque 1 (cimientos y frontera Python↔Go)

Etiquetas: **[Probado]** hay un test que lo comprueba; **[Observado]** lo vi en el clúster Docker real;
**[Especificado]** está definido y probado solo en el simulador (`FakeCluster`), el Go real llega después;
**[Propuesta]** decidido en papel, sin implementar.

## 1. Invariantes y dónde vive cada garantía

| # | Invariante | Dónde se implementa | Cómo se prueba o se falsaría | Estado |
|---|---|---|---|---|
| I1 | Leer un job **nunca** cambia su estado | `application/services/job_service.py` (`get_job`, `list_jobs` solo leen) | `test_job_service::test_reading_a_job_never_changes_it` | [Probado] |
| I2 | El ciclo de un job es `PENDING→RUNNING→SUCCEEDED\|FAILED`; reasignar **no** lo retrocede | `domain/job.py` (`_ALLOWED_TRANSITIONS`, `assign`) | `test_job_cluster_fields::test_reassign_running_job_keeps_running...`, `test_fake_cluster::test_reassigned_running_job_stays_running...` | [Probado] |
| I3 | Un job está `SUCCEEDED` **si y solo si** existe su modelo; ambos se crean en un solo paso | `FakeCluster.report_commit` (especificación de lo que hará el comando Raft de `meta`) | `test_fake_cluster`: commit crea job y modelo juntos; un commit rechazado no deja modelo; commit antes de `started` no deja modelo | [Especificado] |
| I4 | Fencing: solo el `attempt` actual puede iniciar, confirmar o fallar un job | `FakeCluster._check_attempt` → `StaleAttempt` | `test_stale_attempt_cannot_commit...`, `test_stale_attempt_cannot_fail_the_current_one` | [Especificado] |
| I5 | El commit es idempotente por `(job_id, attempt, artifact_key)`; otro artefacto tras el éxito se rechaza | `FakeCluster.report_commit` | `test_commit_is_idempotent...`, `test_commit_with_different_artifact_after_success_is_rejected` | [Especificado] |
| I6 | Un modelo por `job_id`; versiones consecutivas por nombre; un solo activo por nombre | `FakeCluster._create_model`, `set_active` y los repositorios SQLite | `test_model_repository` **parametrizado contra SQLite y FakeCluster** (mismas pruebas, dos implementaciones) | [Probado] |
| I7 | Si el clúster no acepta un job, **no queda ningún job** y el cliente recibe 503 `submission_failed` | `JobService.create_job` (`ClusterUnavailable → SubmissionFailed`) | `test_cluster_unavailable_raises_submission_failed_and_creates_no_job`, `test_api_jobs::test_cluster_unavailable_is_503...` | [Probado] |
| I8 | El runner emite **una sola línea JSON** por stdout, no deja un modelo a medias y trata una petición mal formada con salida 2 | `storm/worker/run.py` (stdout→stderr durante el entrenamiento, `os.replace`) | `test_worker_run` (21 casos, incluido un subproceso real) | [Probado] |
| I9 | Sin token o con token inválido ⇒ 401; rol no permitido ⇒ 403; un token vacío nunca autentica; los tokens no aparecen en logs | `internal/httpx/auth.go`, `internal/config` (`LogValue` oculta secretos) | `httpx_test::TestAuthMatrix`, `service_test::TestTokensNeverAppearInLogs` | [Probado] |
| I10 | Un proceso con configuración inválida no arranca y lista **todos** los errores | `internal/config` (`errors.Join`) | `config_test::TestAllProblemsAreReportedTogether` | [Probado] |
| I11 | Con la misma semilla, la red simulada produce **la misma historia**; con otra, distinta | `internal/simnet` + `internal/clock` (`Manual`: callbacks síncronos en orden de vencimiento) | `simnet_test::TestSameSeedSameHistory...` | [Probado] |
| I12 | Matar un proceso no afecta a sus hermanos; nada lo reinicia por defecto; el apagado alcanza también a los nietos | `internal/nodeinit/supervisor.go` (grupo de procesos por proceso) | `supervisor_test` (11 casos con procesos reales) y F1 en el clúster | [Probado] [Observado] |
| I13 | `/healthz` solo prueba que el proceso está vivo y atiende HTTP | `internal/service`, `storm.api.app` | — (límite, no garantía) | [Observado] |

## 2. Qué se observó en el clúster real (evidencia del Bloque 1)

| Fallo | Observado | Evidencia |
|---|---|---|
| F1 proceso | `kill -9 n2:meta` deja **solo** `meta` de `n2` en `ok=false`; sus otros 3 procesos y los otros 4 nodos siguen sanos | salida de `f1_kill.sh` |
| F2 proceso | `n2:meta` vuelve a responder 1 s tras el arranque por fichero de control | `f2_restart.sh` |
| F2 nodo | `docker kill` + `docker start` de `n3`: los 4 procesos vuelven en 4 s | `f2_restart.sh n3` |
| F3 congelado | `docker pause n1`: el nodo queda `paused`, ni responde ni cae | `f3_slow.sh n1 freeze` |
| F5 | `n4` aislado: `n1→n4` y `n4→n1` no alcanzan; el heal lo reconecta | `f5_partition.sh`, `f7_heal.sh` |
| F6 | `[n1,n2] \| [n3,n4,n5]`: `n1→n2` y `n3→n4` alcanzan; `n1→n3`, `n3→n1`, `n5→n2` no; tras el heal todo alcanza | `f6_partition.sh`, `f7_heal.sh` |
| F4 | `tc netem loss 40%` en `eth0` de `n3`; con 30 peticiones salientes el qdisc contó 70 paquetes descartados frente a 129 enviados (≈35 %), y las 30 peticiones tardaron ~44 s por las retransmisiones de TCP | `tc -s qdisc show dev eth0` (11 dic, 21:14) |

## 3. Predicciones para el sistema final (sin verificar; se contrastan en los Bloques 2 a 6)

| Fallo | Predicción | Garantía que se afirma | Bloque |
|---|---|---|---|
| Cae un `meta` seguidor | Sin efecto visible para el cliente | Disponibilidad | 2 |
| Cae el `meta` líder | Elección en un tiempo acotado por el timeout de elección; durante ese intervalo las escrituras reciben 503 `not_leader` o `no_quorum` y **ninguna se pierde ni se aplica dos veces** | Safety: un job `SUCCEEDED` conserva su modelo | 2 |
| Caen 2 `meta` (procesos o nodos) | Quedan 3 de 5: hay quórum y el servicio sigue | Tolerancia a dos fallos | 2, 6 |
| Caen 3 `meta` | Sin quórum: se rechazan escrituras con `no_quorum`; **no se sirven lecturas linealizables**; no se promete más | Límite declarado | 2 |
| Partición con mayoría y minoría | La mayoría continúa; la minoría rechaza escrituras; al curar, la minoría converge al log de la mayoría | CP | 2, 6 |
| Cae el worker con un job en curso | La lease expira, el job se reasigna con `attempt+1`; el commit del `attempt` viejo se rechaza | Fencing | 3 |
| Se reinicia la API con un job terminado sin consultar | No se pierde nada: el estado vive en `meta` | Cierra H2 | 3, 5 |
| Cae un `store` | Quedan 2 copias; el reparador restaura RF=3 | Durabilidad | 4 |

## 4. Preguntas que pueden hacerme y respuesta corta

- **¿Por qué `get_job` ya no sincroniza?** Dos fuentes de verdad producían H2 y H4. Ahora el estado lo avanzan los eventos del worker aplicados por `meta`, y la API solo lee (I1).
- **¿Por qué un job `RUNNING` reasignado no vuelve a `PENDING`?** Sería un cambio visible del contrato v1. El coste es que durante la reasignación figura `RUNNING` con `worker=null` (I2).
- **¿Qué evita que un worker lento, ya declarado perdido, pise el resultado del nuevo?** El fencing por `attempt`: su `commit` se rechaza con `stale_attempt` (I4) y su artefacto va a otra ruta (`models/{job_id}/{attempt}/…`).
- **¿Por qué un timeout no basta para decir que un nodo cayó?** Puede estar lento o aislado. Lo muestra `TestExampleTimeoutIsSuspicion...` y lo vimos con `freeze` (F3) y con la partición (F5): el nodo seguía vivo.
- **¿Por qué `nodeinit` no reinicia nada?** Para que un `kill` sea un fallo real (F1) y no un fallo tapado. En modo demo se activa con `STORM_NODEINIT_RESTART=on-failure`.
- **¿Qué garantiza que la misma prueba valga para SQLite y para el simulador?** Los tests de contrato corren contra ambos (I6). Si una pasa en uno y falla en otro, el simulador o el contrato están mal.
- **¿Por qué reloj manual y callbacks síncronos?** Con un hilo, la historia es reproducible (I11); con goroutines por canal no lo sería.

## 5. Límites honestos de este bloque

- **No hay todavía ninguna garantía distribuida real.** `meta`, `store` y `worker` solo responden `/healthz`. Lo distribuido lo especifica el simulador; la verificación en Go es el Bloque 2 en adelante.
- **La API corre con `STORM_API_BACKEND=fake`:** cada nodo tiene su estado aislado. Valida la infraestructura, no el sistema.
- **`POST /jobs` idempotente por `job_id`** (mismo id y mismo cuerpo ⇒ 200) está en el protocolo, pero el simulador todavía responde error ante un id repetido.
- **F4 y el retraso de F3** actúan sobre lo que SALE de `eth0`. **F16** mide la API y el simulador, no workers.
- **Tokens estáticos sobre HTTP en claro,** sin protección ante repetición (F20/F21 no se cubren).
- **`datasets/` sigue montado en cada nodo:** SPOF heredado de la Fase 1, marcado como temporal.
- **Memoria:** 5 nodos × 2,5 GB de tope = 12,5 GB sobre una máquina de 15 GiB.
