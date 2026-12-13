package meta

import (
	"crypto/sha1"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
)

// State es la máquina de estados. NO es segura para uso concurrente: raft.Node
// serializa Apply y Read bajo su cerrojo. Las entidades guardadas son inmutables
// (cada transición crea una copia nueva); todo lo que sale se devuelve clonado.
type State struct {
	datasets      map[string]*Dataset
	datasetByName map[string]string
	datasetOrder  []string

	jobs     map[string]*Job
	jobOrder []string

	models       map[string]*Model
	modelOrder   []string
	modelByJob   map[string]string
	modelsByName map[string][]string // por nombre, en orden de versión
	activeByName map[string]string   // un solo activo por nombre: invariante por construcción
}

func NewState() *State {
	return &State{
		datasets: map[string]*Dataset{}, datasetByName: map[string]string{},
		jobs: map[string]*Job{}, models: map[string]*Model{}, modelByJob: map[string]string{},
		modelsByName: map[string][]string{}, activeByName: map[string]string{},
	}
}

// ModelIDFor deriva el id del modelo del job (UUID tipo v5 sobre SHA-1): hay un
// modelo por job, y así Apply no necesita azar y el commit es reproducible.
func ModelIDFor(jobID string) string {
	h := sha1.Sum([]byte("storm-model:" + jobID))
	b := h[:16]
	b[6] = b[6]&0x0f | 0x50
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// Apply implementa raft.StateMachine. Devuelve siempre un Result.
func (s *State) Apply(index uint64, data []byte) any {
	var env envelope
	if err := json.Unmarshal(data, &env); err != nil {
		return Result{Err: rejected(CodeInvalidCommand, "comando ilegible: %v", err)}
	}
	switch env.Type {
	case "create_dataset":
		return run(env.Body, s.createDataset)
	case "create_job":
		return run(env.Body, s.createJob)
	case "assign":
		return run(env.Body, s.assign)
	case "started":
		return run(env.Body, s.started)
	case "commit":
		return run(env.Body, s.commit)
	case "fail":
		return run(env.Body, s.fail)
	case "set_active":
		return run(env.Body, s.setActive)
	}
	return Result{Err: rejected(CodeInvalidCommand, "tipo de comando desconocido %q", env.Type)}
}

func run[T any](body json.RawMessage, f func(T) Result) Result {
	c, err := decode[T](body)
	if err != nil {
		return Result{Err: err}
	}
	return f(c)
}

func fail(code, format string, a ...any) Result { return Result{Err: rejected(code, format, a...)} }

func (s *State) view(m *Model) *ModelView {
	return &ModelView{Model: m.clone(), IsActive: s.activeByName[m.Name] == m.ID}
}

func (s *State) createDataset(c CreateDataset) Result {
	if c.ID == "" || c.Name == "" {
		return fail(CodeInvalidCommand, "dataset sin id o sin nombre")
	}
	if d, ok := s.datasets[c.ID]; ok {
		if d.Name == c.Name && d.Path == c.Path && d.Format == c.Format && d.SizeBytes == c.SizeBytes &&
			d.Checksum == c.Checksum && d.BlobKey == c.BlobKey {
			cp := *d
			return Result{Dataset: &cp, Existing: true} // reintento idempotente
		}
		return fail(CodeDatasetAlreadyExists, "el id %s ya existe con otro contenido", c.ID)
	}
	if other, ok := s.datasetByName[c.Name]; ok {
		return fail(CodeDatasetAlreadyExists, "el nombre %q ya lo usa el dataset %s", c.Name, other)
	}
	d := &Dataset{ID: c.ID, Name: c.Name, Path: c.Path, Format: c.Format, SizeBytes: c.SizeBytes,
		Checksum: c.Checksum, BlobKey: c.BlobKey, CreatedAt: c.At}
	s.datasets[d.ID] = d
	s.datasetByName[d.Name] = d.ID
	s.datasetOrder = append(s.datasetOrder, d.ID)
	cp := *d
	return Result{Dataset: &cp}
}

func (s *State) createJob(c CreateJob) Result {
	if c.ID == "" || c.DatasetID == "" || c.Algorithm == "" {
		return fail(CodeInvalidCommand, "job sin id, dataset o algoritmo")
	}
	if c.Params == nil {
		c.Params = map[string]any{}
	}
	if j, ok := s.jobs[c.ID]; ok {
		if j.DatasetID == c.DatasetID && j.Algorithm == c.Algorithm && reflect.DeepEqual(j.Params, c.Params) {
			return Result{Job: j.clone(), Existing: true} // mismo id y cuerpo: el mismo job (cierra D2)
		}
		return fail(CodeJobIDConflict, "el job %s ya existe con otro cuerpo", c.ID)
	}
	if _, ok := s.datasets[c.DatasetID]; !ok {
		return fail(CodeDatasetNotFound, "dataset %s", c.DatasetID)
	}
	j := &Job{ID: c.ID, DatasetID: c.DatasetID, Algorithm: c.Algorithm, Params: cloneMap(c.Params),
		Status: StatusPending, CreatedAt: c.At}
	s.jobs[j.ID] = j
	s.jobOrder = append(s.jobOrder, j.ID)
	return Result{Job: j.clone()}
}

func (s *State) assign(c Assign) Result {
	j, ok := s.jobs[c.JobID]
	if !ok {
		return fail(CodeJobNotFound, "job %s", c.JobID)
	}
	if j.Status != StatusPending && j.Status != StatusRunning {
		return fail(CodeInvalidTransition, "un job %s no puede asignarse", j.Status)
	}
	if j.Attempt == c.FromAttempt+1 && j.Worker != nil && *j.Worker == c.Worker {
		return Result{Job: j.clone(), Existing: true} // reintento de esta misma asignación
	}
	if j.Attempt != c.FromAttempt {
		return fail(CodeStaleAttempt, "job %s: from_attempt %d, actual %d", j.ID, c.FromAttempt, j.Attempt)
	}
	n := j.clone()
	n.Attempt++
	w := c.Worker
	n.Worker = &w // el estado no cambia: un job RUNNING reasignado sigue RUNNING
	s.jobs[n.ID] = n
	return Result{Job: n.clone()}
}

// checkAttempt: solo el attempt actual (y >= 1) puede mutar el job (fencing).
func checkAttempt(j *Job, attempt int) *Error {
	if attempt < 1 || attempt != j.Attempt {
		return rejected(CodeStaleAttempt, "job %s: attempt %d, actual %d", j.ID, attempt, j.Attempt)
	}
	return nil
}

func (s *State) started(c Started) Result {
	j, ok := s.jobs[c.JobID]
	if !ok {
		return fail(CodeJobNotFound, "job %s", c.JobID)
	}
	if err := checkAttempt(j, c.Attempt); err != nil {
		return Result{Err: err}
	}
	switch j.Status {
	case StatusRunning:
		return Result{Job: j.clone(), Existing: true} // conserva el primer started_at
	case StatusPending:
		n := j.clone()
		n.Status = StatusRunning
		at := c.At
		n.StartedAt = &at
		s.jobs[n.ID] = n
		return Result{Job: n.clone()}
	}
	return fail(CodeJobAlreadyTerminal, "job %s ya está %s", j.ID, j.Status)
}

func (s *State) commit(c Commit) Result {
	j, ok := s.jobs[c.JobID]
	if !ok {
		return fail(CodeJobNotFound, "job %s", c.JobID)
	}
	if err := checkAttempt(j, c.Attempt); err != nil {
		return Result{Err: err}
	}
	switch j.Status {
	case StatusSucceeded:
		if m := s.models[s.modelByJob[j.ID]]; m != nil && m.Artifact.Key == c.Artifact.Key && m.Artifact.Checksum == c.Artifact.Checksum {
			return Result{Job: j.clone(), Model: s.view(m), Existing: true} // idempotente
		}
		return fail(CodeJobAlreadyTerminal, "job %s ya terminó con otro artefacto", j.ID)
	case StatusFailed:
		return fail(CodeJobAlreadyTerminal, "job %s ya está FAILED", j.ID)
	case StatusPending:
		return fail(CodeInvalidTransition, "job %s: PENDING -> SUCCEEDED sin pasar por RUNNING", j.ID)
	}
	ds := s.datasets[j.DatasetID]
	if ds == nil {
		return fail(CodeDatasetNotFound, "dataset %s del job %s", j.DatasetID, j.ID)
	}
	name := ds.Name + "-" + j.Algorithm
	art := c.Artifact
	art.Replicas = append([]string(nil), art.Replicas...)
	m := &Model{
		ID: ModelIDFor(j.ID), Name: name, Version: len(s.modelsByName[name]) + 1, Algorithm: j.Algorithm,
		JobID: j.ID, Metrics: cloneMap(c.Metrics), ArtifactPath: art.Key, Artifact: art, CreatedAt: c.At,
	}
	s.models[m.ID] = m
	s.modelOrder = append(s.modelOrder, m.ID)
	s.modelByJob[j.ID] = m.ID
	s.modelsByName[name] = append(s.modelsByName[name], m.ID)
	s.activeByName[name] = m.ID // el nuevo desactiva al anterior: es un solo puntero

	n := j.clone()
	n.Status = StatusSucceeded
	at := c.At
	n.FinishedAt = &at
	mid := m.ID
	n.ModelID = &mid
	n.Metrics = cloneMap(c.Metrics)
	s.jobs[n.ID] = n
	return Result{Job: n.clone(), Model: s.view(m)}
}

func (s *State) fail(c Fail) Result {
	if !jobErrorCodes[c.ErrorCode] {
		return fail(CodeInvalidCommand, "error_code %q no es un código de job", c.ErrorCode)
	}
	j, ok := s.jobs[c.JobID]
	if !ok {
		return fail(CodeJobNotFound, "job %s", c.JobID)
	}
	if err := checkAttempt(j, c.Attempt); err != nil {
		return Result{Err: err}
	}
	switch j.Status {
	case StatusSucceeded:
		return fail(CodeJobAlreadyTerminal, "job %s ya está SUCCEEDED", j.ID)
	case StatusFailed:
		if j.ErrorCode != nil && *j.ErrorCode == c.ErrorCode {
			return Result{Job: j.clone(), Existing: true} // reintento de un worker que perdió la respuesta
		}
		return fail(CodeJobAlreadyTerminal, "job %s ya está FAILED con otro código", j.ID)
	}
	n := j.clone()
	n.Status = StatusFailed
	at, msg, code := c.At, c.Error, c.ErrorCode
	n.FinishedAt, n.Error, n.ErrorCode = &at, &msg, &code
	s.jobs[n.ID] = n
	return Result{Job: n.clone()}
}

func (s *State) setActive(c SetActive) Result {
	m, ok := s.models[c.ModelID]
	if !ok {
		return fail(CodeModelNotFound, "modelo %s", c.ModelID)
	}
	already := s.activeByName[m.Name] == m.ID
	s.activeByName[m.Name] = m.ID // rollback incluido: apunta a cualquier versión existente
	return Result{Model: s.view(m), Existing: already}
}

// --- lecturas (se ejecutan dentro de raft.Node.Read) ---------------------------

func (s *State) Dataset(id string) (Dataset, bool) {
	d, ok := s.datasets[id]
	if !ok {
		return Dataset{}, false
	}
	return *d, true
}

func (s *State) Datasets() []Dataset {
	out := make([]Dataset, 0, len(s.datasetOrder))
	for _, id := range s.datasetOrder {
		out = append(out, *s.datasets[id])
	}
	return out
}

func (s *State) Job(id string) (Job, bool) {
	j, ok := s.jobs[id]
	if !ok {
		return Job{}, false
	}
	return *j.clone(), true
}

func (s *State) Jobs() []Job {
	out := make([]Job, 0, len(s.jobOrder))
	for _, id := range s.jobOrder {
		out = append(out, *s.jobs[id].clone())
	}
	return out
}

func (s *State) Model(id string) (ModelView, bool) {
	m, ok := s.models[id]
	if !ok {
		return ModelView{}, false
	}
	return *s.view(m), true
}

// Models lista en orden de creación; name != "" filtra por nombre.
func (s *State) Models(name string) []ModelView {
	out := []ModelView{}
	for _, id := range s.modelOrder {
		if m := s.models[id]; name == "" || m.Name == name {
			out = append(out, *s.view(m))
		}
	}
	return out
}

// --- diagnóstico y pruebas ------------------------------------------------------

// Dump serializa TODO el estado de forma canónica (para comparar réplicas).
func (s *State) Dump() []byte {
	type dump struct {
		Datasets []Dataset         `json:"datasets"`
		Jobs     []Job             `json:"jobs"`
		Models   []ModelView       `json:"models"`
		Active   map[string]string `json:"active"`
	}
	d := dump{Datasets: s.Datasets(), Jobs: s.Jobs(), Models: s.Models(""), Active: s.activeByName}
	b, _ := json.Marshal(d) // los mapas se serializan con claves ordenadas
	return b
}

// CheckInvariants comprueba los invariantes de STORM sobre el estado (RAFT.md §15.2).
func (s *State) CheckInvariants() error {
	for _, id := range s.jobOrder {
		j := s.jobs[id]
		switch j.Status {
		case StatusPending:
			if j.StartedAt != nil || j.FinishedAt != nil || j.ModelID != nil {
				return fmt.Errorf("job %s PENDING con campos de ejecución", id)
			}
		case StatusRunning:
			if j.StartedAt == nil || j.Attempt < 1 || j.FinishedAt != nil || j.ModelID != nil {
				return fmt.Errorf("job %s RUNNING inconsistente: %+v", id, j)
			}
		case StatusSucceeded:
			m := s.models[deref(j.ModelID)]
			if m == nil || m.JobID != id || j.FinishedAt == nil || j.Error != nil || s.modelByJob[id] != m.ID {
				return fmt.Errorf("job %s SUCCEEDED sin su modelo", id) // I3
			}
		case StatusFailed:
			if j.FinishedAt == nil || j.ErrorCode == nil || j.ModelID != nil {
				return fmt.Errorf("job %s FAILED inconsistente", id)
			}
		default:
			return fmt.Errorf("job %s con estado %q", id, j.Status)
		}
	}
	for _, id := range s.modelOrder { // I3 en el otro sentido: un modelo implica job SUCCEEDED
		m := s.models[id]
		j := s.jobs[m.JobID]
		if j == nil || j.Status != StatusSucceeded || deref(j.ModelID) != id {
			return fmt.Errorf("modelo %s sin su job SUCCEEDED", id)
		}
	}
	names := make([]string, 0, len(s.modelsByName))
	for n := range s.modelsByName {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		ids := s.modelsByName[n]
		for i, id := range ids {
			if m := s.models[id]; m.Name != n || m.Version != i+1 {
				return fmt.Errorf("versiones de %q no consecutivas en %s", n, id)
			}
		}
		act := s.models[s.activeByName[n]]
		if act == nil || act.Name != n {
			return fmt.Errorf("el nombre %q no tiene un activo válido", n) // I6
		}
	}
	if len(s.activeByName) != len(s.modelsByName) || len(s.modelByJob) != len(s.models) {
		return fmt.Errorf("índices de modelos inconsistentes")
	}
	for name, id := range s.datasetByName {
		if d := s.datasets[id]; d == nil || d.Name != name {
			return fmt.Errorf("índice por nombre de datasets inconsistente: %q", name)
		}
	}
	return nil
}

func deref(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}
