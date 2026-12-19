package meta

import "time"

// Estados de un job (contrato v1, FASE1 §4.2).
const (
	StatusPending   = "PENDING"
	StatusRunning   = "RUNNING"
	StatusSucceeded = "SUCCEEDED"
	StatusFailed    = "FAILED"
)

// Códigos de error de job (PROTOCOLO §8). El texto libre no es contrato.
var jobErrorCodes = map[string]bool{
	"training_error": true, "dataset_unavailable": true, "artifact_upload_failed": true,
	"runner_crashed": true, "worker_lost": true, "max_attempts_exceeded": true,
}

// Estados de un worker (membresía, docs/WORKERS.md §2). SUSPECT no existe en el estado
// replicado: la sospecha vive en la memoria del líder.
const (
	WorkerAlive = "ALIVE"
	WorkerDead  = "DEAD"
)

// Worker es una entrada de la membresía, indexada por node_id. Nunca hay más de una por
// nodo, así que los muertos no se acumulan (H8). La incarnation identifica la instancia.
type Worker struct {
	NodeID       string     `json:"node_id"`
	Addr         string     `json:"addr"`
	CPUs         int        `json:"cpus"`
	Slots        int        `json:"slots"`
	Incarnation  int        `json:"incarnation"`
	Status       string     `json:"status"`
	RegisteredAt time.Time  `json:"registered_at"`
	DeadAt       *time.Time `json:"dead_at"`
}

func (w *Worker) clone() *Worker {
	c := *w
	c.DeadAt = clonePtr(w.DeadAt)
	return &c
}

// Dataset: PROTOCOLO §4.1. Checksum y BlobKey quedan vacíos hasta el Bloque 4.
type Dataset struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Path      string    `json:"path"`
	Format    string    `json:"format"`
	SizeBytes int64     `json:"size_bytes"`
	Checksum  string    `json:"checksum,omitempty"`
	BlobKey   string    `json:"blob_key,omitempty"`
	// Replicas: store que tienen el blob (aditivo, STORE.md §9). Lo gestiona meta; la
	// idempotencia de create_dataset NO lo compara (la reparación lo cambia).
	Replicas  []string  `json:"replicas,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// Job: PROTOCOLO §4.2 (campos v1 y los aditivos attempt, worker, error_code).
type Job struct {
	ID         string         `json:"id"`
	DatasetID  string         `json:"dataset_id"`
	Algorithm  string         `json:"algorithm"`
	Params     map[string]any `json:"params"`
	Status     string         `json:"status"`
	CreatedAt  time.Time      `json:"created_at"`
	StartedAt  *time.Time     `json:"started_at"`
	FinishedAt *time.Time     `json:"finished_at"`
	Error      *string        `json:"error"`
	Metrics    map[string]any `json:"metrics"`
	ModelID    *string        `json:"model_id"`
	Attempt    int            `json:"attempt"`
	Worker     *string        `json:"worker"`
	ErrorCode  *string        `json:"error_code"`
	// WorkerIncarnation: incarnation del worker al que se asignó el attempt actual
	// (aditivo, interno). Junto con Attempt es el token de fencing (WORKERS.md D-2).
	WorkerIncarnation int `json:"worker_incarnation,omitempty"`
}

// Artifact es el artefacto registrado por el commit (PROTOCOLO §5.5).
type Artifact struct {
	Key      string   `json:"key"`
	Checksum string   `json:"checksum"`
	Size     int64    `json:"size"`
	Replicas []string `json:"replicas"`
}

// Model: PROTOCOLO §4.3. ArtifactPath es la clave del blob.
type Model struct {
	ID           string         `json:"id"`
	Name         string         `json:"name"`
	Version      int            `json:"version"`
	Algorithm    string         `json:"algorithm"`
	JobID        string         `json:"job_id"`
	Metrics      map[string]any `json:"metrics"`
	ArtifactPath string         `json:"artifact_path"`
	Artifact     Artifact       `json:"artifact"`
	CreatedAt    time.Time      `json:"created_at"`
}

// ModelView añade is_active, que se calcula del puntero activeByName.
type ModelView struct {
	Model
	IsActive bool `json:"is_active"`
}

// Result es lo que devuelve Apply (como any, para cumplir raft.StateMachine).
// Existing indica que la operación ya estaba aplicada (reintento idempotente): el
// HTTP responde 200 en vez de 201.
type Result struct {
	Worker   *Worker
	Dataset  *Dataset
	Job      *Job
	Model    *ModelView
	Existing bool
	Err      *Error
}

func cloneAny(v any) any {
	switch x := v.(type) {
	case map[string]any:
		return cloneMap(x)
	case []any:
		out := make([]any, len(x))
		for i := range x {
			out[i] = cloneAny(x[i])
		}
		return out
	default:
		return v
	}
}

func cloneMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = cloneAny(v)
	}
	return out
}

func clonePtr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func (j *Job) clone() *Job {
	c := *j
	c.Params, c.Metrics = cloneMap(j.Params), cloneMap(j.Metrics)
	c.StartedAt, c.FinishedAt = clonePtr(j.StartedAt), clonePtr(j.FinishedAt)
	c.Error, c.ModelID, c.Worker, c.ErrorCode = clonePtr(j.Error), clonePtr(j.ModelID), clonePtr(j.Worker), clonePtr(j.ErrorCode)
	return &c
}

func (m Model) clone() Model {
	m.Metrics = cloneMap(m.Metrics)
	m.Artifact.Replicas = append([]string(nil), m.Artifact.Replicas...)
	return m
}
