// Package meta es la máquina de estados determinista de `meta` (datasets, jobs y
// modelos) que replica Raft (docs/RAFT.md §9). Apply solo usa el comando y el
// estado: nada de reloj, azar ni orden de mapas.
package meta

import "fmt"

// Códigos de error de la máquina de estados. Un comando rechazado se CONFIRMA igual
// en el log, no cambia el estado y produce el mismo error en todas las réplicas.
const (
	CodeDatasetNotFound      = "dataset_not_found"
	CodeDatasetAlreadyExists = "dataset_already_exists"
	CodeJobNotFound          = "job_not_found"
	CodeJobIDConflict        = "job_id_conflict"
	CodeStaleAttempt         = "stale_attempt"
	CodeJobAlreadyTerminal   = "job_already_terminal"
	CodeInvalidTransition    = "invalid_transition"
	CodeModelNotFound        = "model_not_found"
	CodeInvalidCommand       = "invalid_command"

	// Bloque 3 (docs/WORKERS.md §4).
	CodeStaleIncarnation = "stale_incarnation" // la incarnation no es la vigente de ese node_id
	CodeWorkerNotAlive   = "worker_not_alive"  // misma incarnation, pero el worker fue expirado (DEAD)
	CodeWorkerNotFound   = "worker_not_found"
	CodeQueueFull        = "queue_full" // la cola de espera alcanzó max_queue

	// Bloque 4 (docs/STORE.md §9).
	CodeInsufficientReplicas = "insufficient_replicas" // menos réplicas distintas que min_replicas
	CodeReplicasConflict     = "replicas_conflict"     // set_replicas con un expect que ya no es el actual
)

// Error es el error determinista de un comando rechazado.
type Error struct {
	Code   string `json:"error"`
	Detail string `json:"detail"`
}

func (e *Error) Error() string { return e.Code + ": " + e.Detail }

func rejected(code, format string, a ...any) *Error {
	return &Error{Code: code, Detail: fmt.Sprintf(format, a...)}
}
