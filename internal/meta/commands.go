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
	// Replicas: los store que confirmaron el blob (STORE.md §9). MinReplicas lo estampa el
	// proponente (como MaxQueue): Apply no lee configuración local. 0 = sin chequeo. Solo se
	// exige cuando hay BlobKey: un dataset registrado por ruta (provisional) no tiene blob.
	Replicas    []string  `json:"replicas,omitempty"`
	MinReplicas int       `json:"min_replicas,omitempty"`
	At          time.Time `json:"at"`
}

type CreateJob struct {
	ID        string         `json:"id"`
	DatasetID string         `json:"dataset_id"`
	Algorithm string         `json:"algorithm"`
	Params    map[string]any `json:"params"`
	// MaxQueue lo estampa el líder (como At): Apply no lee configuración local, así que
	// todas las réplicas deciden igual. 0 = sin tope (tests y herramientas).
	MaxQueue int       `json:"max_queue,omitempty"`
	At       time.Time `json:"at"`
}

// Register da de alta (o re-registra) un worker. La incarnation la asigna Apply:
// anterior+1 para ese node_id. Nonce hace el comando idempotente: un duplicado o un
// mensaje retrasado (F9) no sube la incarnation de un worker vivo.
type Register struct {
	NodeID string    `json:"node_id"`
	Addr   string    `json:"addr"`
	CPUs   int       `json:"cpus"`
	Slots  int       `json:"slots"`
	Nonce  string    `json:"nonce"`
	At     time.Time `json:"at"`
}

// ExpireWorker marca DEAD a un worker. Es un CAS sobre la incarnation: una sospecha
// basada en una incarnation vieja no puede matar a la vigente (un timeout es sospecha).
type ExpireWorker struct {
	NodeID      string    `json:"node_id"`
	Incarnation int       `json:"incarnation"`
	At          time.Time `json:"at"`
}

// RetireWorker borra la entrada de un worker DEAD. NO borra su contador de incarnation.
type RetireWorker struct {
	NodeID      string `json:"node_id"`
	Incarnation int    `json:"incarnation"`
}

// Abandon lo propone el LÍDER (no un worker) cuando agota los attempts: FAILED con
// worker_lost o max_attempts_exceeded. Respeta el fencing por attempt.
type Abandon struct {
	JobID     string    `json:"job_id"`
	Attempt   int       `json:"attempt"`
	ErrorCode string    `json:"error_code"`
	Error     string    `json:"error"`
	At        time.Time `json:"at"`
}

// Assign asigna el job a un worker con attempt+1 (primera asignación o reasignación).
// FromAttempt lo hace compare-and-set e IDEMPOTENTE: una propuesta con resultado
// desconocido (RAFT.md §11) puede reintentarse sin saltar dos attempts.
type Assign struct {
	JobID             string    `json:"job_id"`
	Worker            string    `json:"worker"`
	WorkerIncarnation int       `json:"worker_incarnation"` // exige un worker ALIVE con esta incarnation
	FromAttempt       int       `json:"from_attempt"`
	At                time.Time `json:"at"`
}

// Started, Commit y Fail llevan la identidad del worker (node_id e incarnation): solo
// el worker ALIVE al que se asignó el attempt actual puede mutar el job (WORKERS.md D-2).
type Started struct {
	JobID       string    `json:"job_id"`
	Attempt     int       `json:"attempt"`
	NodeID      string    `json:"node_id"`
	Incarnation int       `json:"incarnation"`
	At          time.Time `json:"at"`
}

// Commit marca SUCCEEDED, crea el modelo y registra el artefacto: UN solo comando.
type Commit struct {
	JobID       string         `json:"job_id"`
	Attempt     int            `json:"attempt"`
	NodeID      string         `json:"node_id"`
	Incarnation int            `json:"incarnation"`
	Artifact    Artifact       `json:"artifact"`
	Metrics     map[string]any `json:"metrics"`
	// MinReplicas lo estampa quien propone: si > 0, el commit exige tantas réplicas DISTINTAS
	// (invariante I4 de STORE.md: un modelo implica artefacto con ≥ min_replicas registradas).
	MinReplicas int       `json:"min_replicas,omitempty"`
	At          time.Time `json:"at"`
}

type Fail struct {
	JobID       string    `json:"job_id"`
	Attempt     int       `json:"attempt"`
	NodeID      string    `json:"node_id"`
	Incarnation int       `json:"incarnation"`
	ErrorCode   string    `json:"error_code"`
	Error       string    `json:"error"`
	At          time.Time `json:"at"`
}

// SetReplicas cambia el conjunto de réplicas registrado de un modelo ("model") o dataset
// ("dataset"). Es compare-and-set: solo se aplica si el conjunto actual es EXACTAMENTE Expect
// (mismo orden). Si ya es igual a Replicas, es éxito idempotente (una propuesta con resultado
// desconocido puede reintentarse). Lo propone el reparador del líder (docs/STORE.md §10).
type SetReplicas struct {
	Kind     string   `json:"kind"`
	ID       string   `json:"id"`
	Expect   []string `json:"expect"`
	Replicas []string `json:"replicas"`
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
	case SetReplicas:
		typ = "set_replicas"
	case Register:
		typ = "register"
	case ExpireWorker:
		typ = "expire_worker"
	case RetireWorker:
		typ = "retire_worker"
	case Abandon:
		typ = "abandon"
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
