# STORM — Pruebas públicas deterministas

Un comando, sin Docker: `bash scripts/test_public.sh` (Go y `uv`). No hay pruebas ocultas.

Esta tabla dice qué prueba cubre cada punto de la campaña mínima común y qué NO cubre.
`tests/unit/test_public_map.py` falla si un fichero o un test citado aquí deja de existir.

| Campaña | Pruebas | No cubre aquí |
|---|---|---|
| 1. Comportamiento normal | `internal/meta/state_test.go::TestCommitMarksJobAndCreatesActiveModelTogether`, `internal/worker/agent_test.go::TestAgentRunsAndCommits`, `tests/unit/test_api_remote_cluster.py` | procesos reales: `scripts/smoke_api.py` |
| 2. Caída de un nodo de servicio | `internal/raft/cluster_test.go::TestProgressWithMajority`, `internal/meta/scheduler_test.go::TestSchedulerExpiresSilentWorkerAndReassigns`, `internal/meta/replicated_test.go::TestReplicatedJobLifecycleExactlyOnceAcrossLeaderCrashes` | `kill -9` real (Bloques 2 a 5) |
| 3. Caída, reinicio y recuperación | `internal/raft/cluster_test.go::TestRestartRecoversWithFileWAL`, `internal/raft/wal_test.go::TestWALTornTailEveryCut`, `internal/store/store_test.go` | pérdida del disco |
| 4. Retraso y pérdida | `internal/raft/cluster_test.go::TestLossAndDuplicatesStillConverge`, `internal/raft/cluster_test.go::TestChaosWithFileWAL`, `internal/worker/agent_test.go::TestSelfLeaseExpiresWhileHeartbeatHangs` | F3 y F4 parcial en el clúster: **no medidos** |
| 5. Partición y heal | `internal/raft/cluster_test.go::TestIsolatedLeaderCannotCommit`, `internal/raft/cluster_test.go::TestDivergentLogsRepairedAfterHeal`, `tests/unit/test_fault_partition.py::test_only_the_first_group_changes_network` | partición unidireccional |
| 6. Duplicados y respuesta perdida | `internal/meta/state_test.go::TestCommitIsIdempotentForSameAttemptAndArtifact`, `internal/meta/state_test.go::TestStaleAttemptCannotCommitAndLeavesNoModel`, `internal/worker/agent_test.go::TestCommitRetriedOnUnknownResult`, `tests/unit/test_api_idempotency_key.py`, `tests/unit/test_meta_client.py` | respuesta perdida a nivel de red (F8): **no medida** |
| 7. Carga concurrente | `internal/meta/scheduler_test.go::TestSchedulerRandomizedKeepsInvariants`, `tests/unit/test_meta_client_waiters.py` | rendimiento |
| 8. Sobrecarga | `internal/meta/server_worker_test.go::TestCreateJobRejectedWhenQueueIsFull`, `tests/unit/test_meta_client_waiters.py::test_requests_beyond_the_limit_give_up_after_one_round` | carga sostenida: `b6_experiments.py s1` y `s2` |
| Dos fallos a la vez | `internal/meta/http_cluster_test.go::TestHTTPClusterSurvivesTwoFailuresIncludingTheLeader`, `internal/meta/repair_test.go::TestRepairerRestoresRFAfterTwoStoresFail` | nodos completos: campañas B4 y B5 |

Los escenarios sobre el clúster real (con Docker) están en `scripts/experiments/` y sus resultados en
`experiments/fase2/`.
