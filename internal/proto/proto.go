// Package proto contiene SOLO los tipos de mensaje y los códigos de error de
// docs/PROTOCOLO.md. No tiene lógica: es el contrato que meta, store, worker y
// la API Python comparten. Si este archivo y el protocolo discrepan, manda el protocolo.
package proto

import "time"

// Códigos de error internos (PROTOCOLO §8).
const (
	ErrUnauthenticated    = "unauthenticated"
	ErrForbidden          = "forbidden"
	ErrNotLeader          = "not_leader"
	ErrNoQuorum           = "no_quorum"
	ErrStaleAttempt       = "stale_attempt"
	ErrStaleIncarnation   = "stale_incarnation"
	ErrJobIDConflict      = "job_id_conflict"
	ErrJobAlreadyTerminal = "job_already_terminal"
	ErrBlobConflict       = "blob_conflict"
	ErrBlobNotFound       = "blob_not_found"
	ErrChecksumMismatch   = "checksum_mismatch"
)

// Códigos de error de un job (PROTOCOLO §8). Deben coincidir con JobErrorCode en Python.
const (
	JobErrTraining       = "training_error"
	JobErrDatasetUnavail = "dataset_unavailable"
	JobErrArtifactUpload = "artifact_upload_failed"
	JobErrRunnerCrashed  = "runner_crashed"
	JobErrWorkerLost     = "worker_lost"
	JobErrMaxAttempts    = "max_attempts_exceeded"
)

// Ref identifica un intento concreto: es el token de fencing.
type Ref struct {
	JobID   string `json:"job_id"`
	Attempt int    `json:"attempt"`
}

// Leader es la pista que devuelve un meta que no es líder (PROTOCOLO §3).
type Leader struct {
	NodeID string `json:"node_id"`
	Addr   string `json:"addr"`
}

// NotLeaderBody es el cuerpo de un 503 not_leader.
type NotLeaderBody struct {
	Error  string  `json:"error"`
	Detail string  `json:"detail"`
	Leader *Leader `json:"leader"`
}

// --- worker -> meta (PROTOCOLO §5) ---

type RegisterRequest struct {
	NodeID string  `json:"node_id"`
	Addr   string  `json:"addr"`
	CPUs   float64 `json:"cpus"`
}

type RegisterResponse struct {
	Incarnation uint64 `json:"incarnation"`
	HeartbeatMS int    `json:"heartbeat_ms"`
	LeaseMS     int    `json:"lease_ms"`
}

type HeartbeatRequest struct {
	NodeID      string `json:"node_id"`
	Incarnation uint64 `json:"incarnation"`
	Running     []Ref  `json:"running"`
}

type HeartbeatResponse struct {
	Revoke []Ref `json:"revoke"`
}

type ClaimRequest struct {
	NodeID      string `json:"node_id"`
	Incarnation uint64 `json:"incarnation"`
	FreeSlots   int    `json:"free_slots"`
}

type DatasetRef struct {
	ID       string `json:"id"`
	BlobKey  string `json:"blob_key"`
	Checksum string `json:"checksum"`
	Format   string `json:"format"`
}

type Assignment struct {
	Ref
	Dataset        DatasetRef     `json:"dataset"`
	Algorithm      string         `json:"algorithm"`
	Params         map[string]any `json:"params"`
	LeaseExpiresAt time.Time      `json:"lease_expires_at"`
}

type ClaimResponse struct {
	Assignments []Assignment `json:"assignments"`
}

type StartedRequest struct {
	NodeID      string    `json:"node_id"`
	Incarnation uint64    `json:"incarnation"`
	Attempt     int       `json:"attempt"`
	StartedAt   time.Time `json:"started_at"`
}

type Artifact struct {
	Key      string   `json:"key"`
	Checksum string   `json:"checksum"`
	Size     int64    `json:"size"`
	Replicas []string `json:"replicas"`
}

type CommitRequest struct {
	NodeID      string         `json:"node_id"`
	Incarnation uint64         `json:"incarnation"`
	Attempt     int            `json:"attempt"`
	FinishedAt  time.Time      `json:"finished_at"`
	Artifact    Artifact       `json:"artifact"`
	Metrics     map[string]any `json:"metrics"`
}

type FailRequest struct {
	NodeID      string    `json:"node_id"`
	Incarnation uint64    `json:"incarnation"`
	Attempt     int       `json:"attempt"`
	FinishedAt  time.Time `json:"finished_at"`
	ErrorCode   string    `json:"error_code"`
	Error       string    `json:"error"`
}

// --- worker (Go) -> runner (Python) (PROTOCOLO §7) ---

type RunnerInput struct {
	JobID       string         `json:"job_id"`
	Attempt     int            `json:"attempt"`
	Algorithm   string         `json:"algorithm"`
	Params      map[string]any `json:"params"`
	DatasetPath string         `json:"dataset_path"`
	OutputDir   string         `json:"output_dir"`
}

type RunnerOutput struct {
	OK           bool           `json:"ok"`
	Metrics      map[string]any `json:"metrics,omitempty"`
	ArtifactFile string         `json:"artifact_file,omitempty"`
	ErrorCode    string         `json:"error_code,omitempty"`
	Error        string         `json:"error,omitempty"`
}
