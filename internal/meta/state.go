package meta

import (
	"crypto/sha1"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"time"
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

	// Membresía (docs/WORKERS.md §2). Un worker por node_id: los muertos no se acumulan.
	workers map[string]*Worker
	// incarnations[node] solo crece y NUNCA se borra, ni al retirar el worker (invariante W1).
	incarnations map[string]int
	// regNonces[node+"\x00"+nonce] = incarnation asignada: hace idempotente a Register
	// frente a duplicados y mensajes retrasados (F9).
	regNonces map[string]int
}

func NewState() *State {
	return &State{
		datasets: map[string]*Dataset{}, datasetByName: map[string]string{},
		jobs: map[string]*Job{}, models: map[string]*Model{}, modelByJob: map[string]string{},
		modelsByName: map[string][]string{}, activeByName: map[string]string{},
		workers: map[string]*Worker{}, incarnations: map[string]int{}, regNonces: map[string]int{},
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
	case "set_replicas":
		return run(env.Body, s.setReplicas)
	case "register":
		return run(env.Body, s.register)
	case "expire_worker":
		return run(env.Body, s.expireWorker)
	case "retire_worker":
		return run(env.Body, s.retireWorker)
	case "abandon":
		return run(env.Body, s.abandon)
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
			cp := cloneDataset(d)
			return Result{Dataset: &cp, Existing: true} // reintento idempotente (Replicas no se compara)
		}
		return fail(CodeDatasetAlreadyExists, "el id %s ya existe con otro contenido", c.ID)
	}
	if other, ok := s.datasetByName[c.Name]; ok {
		return fail(CodeDatasetAlreadyExists, "el nombre %q ya lo usa el dataset %s", c.Name, other)
	}
	reps := distinctIDs(c.Replicas)
	if c.BlobKey != "" && c.MinReplicas > 0 && len(reps) < c.MinReplicas {
		return fail(CodeInsufficientReplicas, "el dataset exige %d réplicas distintas y trae %d", c.MinReplicas, len(reps))
	}
	d := &Dataset{ID: c.ID, Name: c.Name, Path: c.Path, Format: c.Format, SizeBytes: c.SizeBytes,
		Checksum: c.Checksum, BlobKey: c.BlobKey, Replicas: reps, CreatedAt: c.At}
	s.datasets[d.ID] = d
	s.datasetByName[d.Name] = d.ID
	s.datasetOrder = append(s.datasetOrder, d.ID)
	cp := cloneDataset(d)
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
	// El reintento de un id ya admitido se resolvió arriba, así que NO consume cola (W6).
	if c.MaxQueue > 0 && s.Waiting() >= c.MaxQueue {
		return fail(CodeQueueFull, "la cola de espera ya tiene %d jobs (tope %d)", s.Waiting(), c.MaxQueue)
	}
	j := &Job{ID: c.ID, DatasetID: c.DatasetID, Algorithm: c.Algorithm, Params: cloneMap(c.Params),
		Status: StatusPending, CreatedAt: c.At}
	s.jobs[j.ID] = j
	s.jobOrder = append(s.jobOrder, j.ID)
	return Result{Job: j.clone()}
}

// --- membresía ------------------------------------------------------------------

func (s *State) register(c Register) Result {
	if c.NodeID == "" || c.Nonce == "" || c.CPUs < 1 || c.Slots < 1 {
		return fail(CodeInvalidCommand, "register exige node_id, nonce, cpus >= 1 y slots >= 1")
	}
	key := c.NodeID + "\x00" + c.Nonce
	if inc, seen := s.regNonces[key]; seen {
		// Duplicado o mensaje retrasado: nunca sube la incarnation (W1).
		if w := s.workers[c.NodeID]; w != nil && w.Incarnation == inc {
			return Result{Worker: w.clone(), Existing: true}
		}
		return fail(CodeStaleIncarnation, "el register de %s (incarnation %d) ya quedó superado o retirado", c.NodeID, inc)
	}
	inc := s.incarnations[c.NodeID] + 1
	s.incarnations[c.NodeID] = inc
	s.regNonces[key] = inc
	w := &Worker{NodeID: c.NodeID, Addr: c.Addr, CPUs: c.CPUs, Slots: c.Slots, Incarnation: inc,
		Status: WorkerAlive, RegisteredAt: c.At}
	s.workers[c.NodeID] = w
	return Result{Worker: w.clone()}
}

func (s *State) expireWorker(c ExpireWorker) Result {
	w, ok := s.workers[c.NodeID]
	if !ok {
		return fail(CodeWorkerNotFound, "worker %s", c.NodeID)
	}
	if c.Incarnation != w.Incarnation {
		return fail(CodeStaleIncarnation, "worker %s: incarnation %d, vigente %d", c.NodeID, c.Incarnation, w.Incarnation)
	}
	if w.Status == WorkerDead {
		return Result{Worker: w.clone(), Existing: true}
	}
	n := w.clone()
	n.Status = WorkerDead
	at := c.At
	n.DeadAt = &at
	s.workers[n.NodeID] = n
	return Result{Worker: n.clone()}
}

func (s *State) retireWorker(c RetireWorker) Result {
	w, ok := s.workers[c.NodeID]
	if !ok {
		return Result{Existing: true} // ya retirado: idempotente
	}
	if c.Incarnation != w.Incarnation {
		return fail(CodeStaleIncarnation, "worker %s: incarnation %d, vigente %d", c.NodeID, c.Incarnation, w.Incarnation)
	}
	if w.Status != WorkerDead {
		return fail(CodeInvalidTransition, "un worker %s no se retira", w.Status)
	}
	delete(s.workers, c.NodeID) // el contador s.incarnations NO se toca (W1)
	return Result{}
}

// validAssignment: el job tiene un attempt asignado a un worker que sigue ALIVE con la
// misma incarnation. Sin eso, el job está «esperando» (cola) aunque tenga attempt >= 1.
func (s *State) validAssignment(j *Job) bool {
	if j.Attempt < 1 || j.Worker == nil {
		return false
	}
	w := s.workers[*j.Worker]
	return w != nil && w.Status == WorkerAlive && w.Incarnation == j.WorkerIncarnation
}

// Waiting cuenta los jobs no terminales sin asignación válida (la cola de espera).
func (s *State) Waiting() int {
	n := 0
	for _, j := range s.jobs {
		if (j.Status == StatusPending || j.Status == StatusRunning) && !s.validAssignment(j) {
			n++
		}
	}
	return n
}

// identity: solo el worker ALIVE y vigente al que se asignó el attempt actual puede mutar
// el job. Para la safety basta el attempt (checkAttempt); esto evita que un zombi actúe
// entre una expiración falsa y la reasignación (WORKERS.md D-2, W2).
func (s *State) identity(j *Job, node string, inc int) *Error {
	if j.Worker == nil || *j.Worker != node {
		return rejected(CodeStaleAttempt, "job %s no está asignado a %q", j.ID, node)
	}
	w := s.workers[node]
	if inc < 1 || w == nil || inc != w.Incarnation || inc != j.WorkerIncarnation {
		return rejected(CodeStaleIncarnation, "job %s: incarnation %d de %s no es la vigente", j.ID, inc, node)
	}
	if w.Status != WorkerAlive {
		return rejected(CodeWorkerNotAlive, "el worker %s (incarnation %d) fue expirado: debe re-registrarse", node, inc)
	}
	return nil
}

// --- jobs -----------------------------------------------------------------------

func (s *State) assign(c Assign) Result {
	j, ok := s.jobs[c.JobID]
	if !ok {
		return fail(CodeJobNotFound, "job %s", c.JobID)
	}
	if c.WorkerIncarnation < 1 {
		return fail(CodeInvalidCommand, "assign exige worker_incarnation >= 1")
	}
	if j.Status != StatusPending && j.Status != StatusRunning {
		return fail(CodeInvalidTransition, "un job %s no puede asignarse", j.Status)
	}
	if j.Attempt == c.FromAttempt+1 && j.Worker != nil && *j.Worker == c.Worker && j.WorkerIncarnation == c.WorkerIncarnation {
		return Result{Job: j.clone(), Existing: true} // reintento de esta misma asignación
	}
	if j.Attempt != c.FromAttempt {
		return fail(CodeStaleAttempt, "job %s: from_attempt %d, actual %d", j.ID, c.FromAttempt, j.Attempt)
	}
	w := s.workers[c.Worker]
	switch {
	case w == nil:
		return fail(CodeWorkerNotFound, "worker %s", c.Worker)
	case w.Incarnation != c.WorkerIncarnation:
		return fail(CodeStaleIncarnation, "worker %s: incarnation %d, vigente %d", c.Worker, c.WorkerIncarnation, w.Incarnation)
	case w.Status != WorkerAlive:
		return fail(CodeWorkerNotAlive, "worker %s está %s", c.Worker, w.Status)
	}
	n := j.clone()
	n.Attempt++
	wk := c.Worker
	n.Worker = &wk // el estado no cambia: un job RUNNING reasignado sigue RUNNING
	n.WorkerIncarnation = c.WorkerIncarnation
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
		if err := s.identity(j, c.NodeID, c.Incarnation); err != nil {
			return Result{Err: err} // un zombi no recibe un «ya aplicado»
		}
		return Result{Job: j.clone(), Existing: true} // conserva el primer started_at
	case StatusPending:
		if err := s.identity(j, c.NodeID, c.Incarnation); err != nil {
			return Result{Err: err}
		}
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
		// Un reintento idempotente se acepta aunque el worker haya sido expirado después (F8).
		if m := s.models[s.modelByJob[j.ID]]; m != nil && m.Artifact.Key == c.Artifact.Key && m.Artifact.Checksum == c.Artifact.Checksum {
			return Result{Job: j.clone(), Model: s.view(m), Existing: true}
		}
		return fail(CodeJobAlreadyTerminal, "job %s ya terminó con otro artefacto", j.ID)
	case StatusFailed:
		return fail(CodeJobAlreadyTerminal, "job %s ya está FAILED", j.ID)
	case StatusPending:
		return fail(CodeInvalidTransition, "job %s: PENDING -> SUCCEEDED sin pasar por RUNNING", j.ID)
	}
	if err := s.identity(j, c.NodeID, c.Incarnation); err != nil {
		return Result{Err: err}
	}
	ds := s.datasets[j.DatasetID]
	if ds == nil {
		return fail(CodeDatasetNotFound, "dataset %s del job %s", j.DatasetID, j.ID)
	}
	reps := distinctIDs(c.Artifact.Replicas)
	if c.MinReplicas > 0 && len(reps) < c.MinReplicas { // I4: sin réplicas suficientes no hay modelo
		return fail(CodeInsufficientReplicas, "el artefacto exige %d réplicas distintas y trae %d", c.MinReplicas, len(reps))
	}
	name := ds.Name + "-" + j.Algorithm
	art := c.Artifact
	art.Replicas = reps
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

// failJob pasa un job no terminal a FAILED. Lo comparten fail (worker) y abandon (líder).
func (s *State) failJob(j *Job, code, msg string, at time.Time) Result {
	n := j.clone()
	n.Status = StatusFailed
	n.FinishedAt, n.Error, n.ErrorCode = &at, &msg, &code
	s.jobs[n.ID] = n
	return Result{Job: n.clone()}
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
	if err := s.identity(j, c.NodeID, c.Incarnation); err != nil {
		return Result{Err: err}
	}
	return s.failJob(j, c.ErrorCode, c.Error, c.At)
}

// abandon: el líder da por perdido el job al agotar los attempts. Sin identidad de
// worker (no la hay), pero con fencing por attempt: no puede abandonar un attempt que ya
// se reasignó.
func (s *State) abandon(c Abandon) Result {
	if c.ErrorCode != "worker_lost" && c.ErrorCode != "max_attempts_exceeded" {
		return fail(CodeInvalidCommand, "abandon solo admite worker_lost o max_attempts_exceeded, no %q", c.ErrorCode)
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
			return Result{Job: j.clone(), Existing: true}
		}
		return fail(CodeJobAlreadyTerminal, "job %s ya está FAILED con otro código", j.ID)
	}
	return s.failJob(j, c.ErrorCode, c.Error, c.At)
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
	return cloneDataset(d), true
}

func (s *State) Datasets() []Dataset {
	out := make([]Dataset, 0, len(s.datasetOrder))
	for _, id := range s.datasetOrder {
		out = append(out, cloneDataset(s.datasets[id]))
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

func (s *State) Worker(node string) (Worker, bool) {
	w, ok := s.workers[node]
	if !ok {
		return Worker{}, false
	}
	return *w.clone(), true
}

// Workers lista la membresía ordenada por node_id (orden estable, no de mapa).
func (s *State) Workers() []Worker {
	out := make([]Worker, 0, len(s.workers))
	for _, w := range s.workers {
		out = append(out, *w.clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].NodeID < out[j].NodeID })
	return out
}

// CheckWorker valida la identidad de un worker en heartbeat y claim: registrado, con la
// incarnation vigente y ALIVE. Debe llamarse dentro de una lectura linealizable.
func (s *State) CheckWorker(node string, inc int) *Error {
	w, ok := s.workers[node]
	switch {
	case !ok:
		return rejected(CodeStaleIncarnation, "worker %s no está registrado: debe registrarse", node)
	case inc != w.Incarnation:
		return rejected(CodeStaleIncarnation, "worker %s: incarnation %d, vigente %d", node, inc, w.Incarnation)
	case w.Status != WorkerAlive:
		return rejected(CodeWorkerNotAlive, "el worker %s fue expirado: debe re-registrarse", node)
	}
	return nil
}

// Holds dice si el estado atribuye ese intento a ese worker e incarnation (y sigue vivo el job).
func (s *State) Holds(node string, inc int, ref JobRef) bool {
	j, ok := s.jobs[ref.JobID]
	return ok && (j.Status == StatusPending || j.Status == StatusRunning) && j.Attempt == ref.Attempt &&
		j.Worker != nil && *j.Worker == node && j.WorkerIncarnation == inc
}

// Incarnation devuelve el contador de ese node_id (0 si nunca se registró).
func (s *State) Incarnation(node string) int { return s.incarnations[node] }

// --- diagnóstico y pruebas ------------------------------------------------------

// Dump serializa TODO el estado de forma canónica (para comparar réplicas).
func (s *State) Dump() []byte {
	type dump struct {
		Datasets []Dataset         `json:"datasets"`
		Jobs     []Job             `json:"jobs"`
		Models   []ModelView       `json:"models"`
		Active   map[string]string `json:"active"`
		Workers  []Worker          `json:"workers"`
		Incs     map[string]int    `json:"incarnations"`
		Nonces   map[string]int    `json:"nonces"`
	}
	d := dump{Datasets: s.Datasets(), Jobs: s.Jobs(), Models: s.Models(""), Active: s.activeByName,
		Workers: s.Workers(), Incs: s.incarnations, Nonces: s.regNonces}
	b, _ := json.Marshal(d) // los mapas se serializan con claves ordenadas
	return b
}

// CheckInvariants comprueba los invariantes de STORM sobre el estado (RAFT.md §15.2).
func (s *State) CheckInvariants() error {
	for _, id := range s.jobOrder {
		j := s.jobs[id]
		if j.Attempt >= 1 { // W: todo attempt tiene un worker y una incarnation que existieron
			if j.Worker == nil || j.WorkerIncarnation < 1 || j.WorkerIncarnation > s.incarnations[*j.Worker] {
				return fmt.Errorf("job %s con attempt %d sin identidad de worker válida: %+v", id, j.Attempt, j)
			}
		} else if j.Worker != nil || j.WorkerIncarnation != 0 {
			return fmt.Errorf("job %s sin attempt pero con worker", id)
		}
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
	for _, id := range s.modelOrder { // R: un conjunto de réplicas nunca repite un nodo
		if r := s.models[id].Artifact.Replicas; len(distinctIDs(r)) != len(r) {
			return fmt.Errorf("modelo %s con réplicas repetidas o vacías: %v", id, r)
		}
	}
	for _, id := range s.datasetOrder {
		if r := s.datasets[id].Replicas; len(distinctIDs(r)) != len(r) {
			return fmt.Errorf("dataset %s con réplicas repetidas o vacías: %v", id, r)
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
	nodes := make([]string, 0, len(s.workers))
	for n := range s.workers {
		nodes = append(nodes, n)
	}
	sort.Strings(nodes)
	for _, n := range nodes { // W1: la incarnation de un worker nunca supera su contador
		w := s.workers[n]
		if w.NodeID != n || w.Incarnation < 1 || w.Incarnation > s.incarnations[n] {
			return fmt.Errorf("worker %s con incarnation %d fuera de [1,%d]", n, w.Incarnation, s.incarnations[n])
		}
		if (w.Status != WorkerAlive && w.Status != WorkerDead) || (w.Status == WorkerDead) != (w.DeadAt != nil) {
			return fmt.Errorf("worker %s con estado inconsistente: %+v", n, w)
		}
	}
	for k, v := range s.regNonces {
		if v < 1 {
			return fmt.Errorf("nonce %q con incarnation %d", k, v)
		}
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
