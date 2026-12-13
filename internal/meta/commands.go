package meta

import (
	"encoding/json"
	"fmt"
	"time"
)

// Comandos replicados por Raft. Cada uno lleva su marca de tiempo `at` DENTRO:
// la pone quien propone (el líder, o el worker en started/commit/fail), de modo
// que Apply no consulta ningún reloj. Los tiempos son informativos (RAFT.md §9).

type CreateDataset struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Path      string    `json:"path"`
	Format    string    `json:"format"`
	SizeBytes int64     `json:"size_bytes"`
	Checksum  string    `json:"checksum,omitempty"`
	BlobKey   string    `json:"blob_key,omitempty"`
	At        time.Time `json:"at"`
}

type CreateJob struct {
	ID        string         `json:"id"`
	DatasetID string         `json:"dataset_id"`
	Algorithm string         `json:"algorithm"`
	Params    map[string]any `json:"params"`
	At        time.Time      `json:"at"`
}

// Assign asigna el job a un worker con attempt+1 (primera asignación o reasignación).
// FromAttempt lo hace compare-and-set e IDEMPOTENTE: una propuesta con resultado
// desconocido (RAFT.md §11) puede reintentarse sin saltar dos attempts.
type Assign struct {
	JobID       string    `json:"job_id"`
	Worker      string    `json:"worker"`
	FromAttempt int       `json:"from_attempt"`
	At          time.Time `json:"at"`
}

type Started struct {
	JobID   string    `json:"job_id"`
	Attempt int       `json:"attempt"`
	At      time.Time `json:"at"`
}

// Commit marca SUCCEEDED, crea el modelo y registra el artefacto: UN solo comando.
type Commit struct {
	JobID    string         `json:"job_id"`
	Attempt  int            `json:"attempt"`
	Artifact Artifact       `json:"artifact"`
	Metrics  map[string]any `json:"metrics"`
	At       time.Time      `json:"at"`
}

type Fail struct {
	JobID     string    `json:"job_id"`
	Attempt   int       `json:"attempt"`
	ErrorCode string    `json:"error_code"`
	Error     string    `json:"error"`
	At        time.Time `json:"at"`
}

type SetActive struct {
	ModelID string `json:"model_id"`
}

type envelope struct {
	Type string          `json:"type"`
	Body json.RawMessage `json:"body"`
}

// Encode serializa un comando para Raft.
func Encode(cmd any) ([]byte, error) {
	var typ string
	switch cmd.(type) {
	case CreateDataset:
		typ = "create_dataset"
	case CreateJob:
		typ = "create_job"
	case Assign:
		typ = "assign"
	case Started:
		typ = "started"
	case Commit:
		typ = "commit"
	case Fail:
		typ = "fail"
	case SetActive:
		typ = "set_active"
	default:
		return nil, fmt.Errorf("meta: comando desconocido %T", cmd)
	}
	body, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	return json.Marshal(envelope{Type: typ, Body: body})
}

func decode[T any](body json.RawMessage) (T, *Error) {
	var v T
	if err := json.Unmarshal(body, &v); err != nil {
		return v, rejected(CodeInvalidCommand, "cuerpo ilegible: %v", err)
	}
	return v, nil
}
