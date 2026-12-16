package meta_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/John31415/storm/internal/meta"
)

// Port de tests/unit/test_fake_cluster.py (la especificación ejecutable que dejó el
// Bloque 1). Cada test indica el test Python del que viene. Los comandos pasan por
// Encode/Apply, el mismo camino que seguirán dentro de Raft.

var T0 = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

type env struct {
	t   *testing.T
	s   *meta.State
	idx uint64
	n   int // contador de nonces
}

func newEnv(t *testing.T) *env {
	e := &env{t: t, s: meta.NewState()}
	e.ok(meta.CreateDataset{ID: "d-1", Name: "auto-mpg", Path: "mpg.csv", Format: "csv", SizeBytes: 8, At: T0})
	return e
}

// register registra (o re-registra) un worker con un nonce nuevo y devuelve su estado.
func (e *env) register(node string) meta.Worker {
	e.t.Helper()
	e.n++
	return *e.ok(meta.Register{NodeID: node, Addr: node + ":7003", CPUs: 2, Slots: 1,
		Nonce: fmt.Sprintf("%s-%d", node, e.n), At: T0}).Worker
}

// holder devuelve (worker, incarnation) a quien está asignado el job ahora.
func (e *env) holder(jobID string) (string, int) {
	if j, ok := e.s.Job(jobID); ok && j.Worker != nil {
		return *j.Worker, j.WorkerIncarnation
	}
	return "", 0
}

// fill completa la identidad que los tests antiguos no conocían (D-2 de WORKERS.md):
// una asignación sin incarnation usa la del worker ALIVE (registrándolo si hace falta) y
// started/commit/fail sin identidad usan la del worker al que está asignado el job.
// Un comando con identidad explícita NO se toca: así los tests de zombis la fijan a mano.
func (e *env) fill(cmd any) any {
	switch c := cmd.(type) {
	case meta.Assign:
		if _, exists := e.s.Job(c.JobID); !exists {
			return c // job inexistente: que Apply lo rechace sin que el helper toque el estado
		}
		if c.WorkerIncarnation == 0 {
			w, ok := e.s.Worker(c.Worker)
			if !ok || w.Status != meta.WorkerAlive {
				w = e.register(c.Worker)
			}
			c.WorkerIncarnation = w.Incarnation
		}
		return c
	case meta.Started:
		if c.NodeID == "" && c.Incarnation == 0 {
			c.NodeID, c.Incarnation = e.holder(c.JobID)
		}
		return c
	case meta.Commit:
		if c.NodeID == "" && c.Incarnation == 0 {
			c.NodeID, c.Incarnation = e.holder(c.JobID)
		}
		return c
	case meta.Fail:
		if c.NodeID == "" && c.Incarnation == 0 {
			c.NodeID, c.Incarnation = e.holder(c.JobID)
		}
		return c
	}
	return cmd
}

func (e *env) do(cmd any) meta.Result {
	e.t.Helper()
	cmd = e.fill(cmd)
	data, err := meta.Encode(cmd)
	if err != nil {
		e.t.Fatal(err)
	}
	e.idx++
	r, ok := e.s.Apply(e.idx, data).(meta.Result)
	if !ok {
		e.t.Fatalf("Apply no devolvió meta.Result")
	}
	if err := e.s.CheckInvariants(); err != nil {
		e.t.Fatalf("invariante roto tras %T: %v", cmd, err)
	}
	return r
}

func (e *env) ok(cmd any) meta.Result {
	e.t.Helper()
	r := e.do(cmd)
	if r.Err != nil {
		e.t.Fatalf("%T rechazado: %v", cmd, r.Err)
	}
	return r
}

func (e *env) rejects(code string, cmd any) {
	e.t.Helper()
	r := e.do(cmd)
	if r.Err == nil || r.Err.Code != code {
		e.t.Fatalf("%T: esperaba %s, dio %+v", cmd, code, r.Err)
	}
}

func (e *env) submit(id string) {
	e.t.Helper()
	e.ok(meta.CreateJob{ID: id, DatasetID: "d-1", Algorithm: "linear_regression", At: T0})
}

func (e *env) job(id string) meta.Job {
	j, ok := e.s.Job(id)
	if !ok {
		e.t.Fatalf("job %s no existe", id)
	}
	return j
}

// assign aplica una asignación con from_attempt = el attempt actual.
func (e *env) assign(id, worker string) meta.Result {
	e.t.Helper()
	return e.ok(meta.Assign{JobID: id, Worker: worker, FromAttempt: e.job(id).Attempt, At: T0})
}

// run: asigna (si hace falta) y marca RUNNING.
func (e *env) run(id, worker string) {
	e.t.Helper()
	if e.job(id).Attempt == 0 {
		e.assign(id, worker)
	}
	e.ok(meta.Started{JobID: id, Attempt: e.job(id).Attempt, At: T0})
}

func art(key string) meta.Artifact {
	return meta.Artifact{Key: key, Checksum: "sha256:" + key, Size: 10, Replicas: []string{"n1", "n2", "n3"}}
}

func (e *env) finish(id, key string, r2 float64) meta.Result {
	e.t.Helper()
	e.run(id, "w1")
	return e.ok(meta.Commit{JobID: id, Attempt: e.job(id).Attempt, Artifact: art(key), Metrics: map[string]any{"r2": r2}, At: T0})
}

// test_commit_marks_job_and_creates_active_model_together
func TestCommitMarksJobAndCreatesActiveModelTogether(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	e.run("j", "w1")
	at := T0.Add(time.Minute)
	r := e.ok(meta.Commit{JobID: "j", Attempt: 1, Artifact: art("models/j/1/model.joblib"), Metrics: map[string]any{"r2": 0.9}, At: at})
	if r.Job.Status != meta.StatusSucceeded || r.Job.FinishedAt == nil || !r.Job.FinishedAt.Equal(at) {
		t.Fatalf("job: %+v", r.Job)
	}
	m, ok := e.s.Model(*r.Job.ModelID)
	if !ok || m.Name != "auto-mpg-linear_regression" || m.Version != 1 || !m.IsActive {
		t.Fatalf("modelo: %+v", m)
	}
	if m.ArtifactPath != "models/j/1/model.joblib" || m.JobID != "j" || m.Artifact.Checksum == "" || len(m.Artifact.Replicas) != 3 {
		t.Fatalf("artefacto registrado: %+v", m)
	}
	if m.ID != meta.ModelIDFor("j") {
		t.Fatal("el id del modelo debe derivarse del job_id")
	}
}

// test_commit_is_idempotent_for_same_attempt_and_artifact
func TestCommitIsIdempotentForSameAttemptAndArtifact(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	first := e.finish("j", "k", 0.9)
	again := e.do(meta.Commit{JobID: "j", Attempt: 1, Artifact: art("k"), Metrics: map[string]any{"r2": 0.9}, At: T0})
	if again.Err != nil || !again.Existing || *again.Job.ModelID != *first.Job.ModelID {
		t.Fatalf("el commit repetido debía ser idempotente: %+v", again)
	}
	if n := len(e.s.Models("")); n != 1 {
		t.Fatalf("modelos: %d", n)
	}
}

// test_commit_with_different_artifact_after_success_is_rejected
// (★ también se rechaza el mismo key con OTRO checksum: PROTOCOLO §5.5)
func TestCommitWithDifferentArtifactAfterSuccessIsRejected(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	e.finish("j", "k1", 0)
	e.rejects(meta.CodeJobAlreadyTerminal, meta.Commit{JobID: "j", Attempt: 1, Artifact: art("k2"), At: T0})
	other := art("k1")
	other.Checksum = "sha256:distinto"
	e.rejects(meta.CodeJobAlreadyTerminal, meta.Commit{JobID: "j", Attempt: 1, Artifact: other, At: T0})
	if n := len(e.s.Models("")); n != 1 {
		t.Fatalf("modelos: %d", n)
	}
}

// test_stale_attempt_cannot_commit_and_leaves_no_model
func TestStaleAttemptCannotCommitAndLeavesNoModel(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	e.run("j", "n1")    // attempt 1
	e.assign("j", "n2") // lease perdida: attempt 2
	e.rejects(meta.CodeStaleAttempt, meta.Commit{JobID: "j", Attempt: 1, Artifact: art("k"), At: T0})
	if len(e.s.Models("")) != 0 || e.job("j").Status != meta.StatusRunning {
		t.Fatal("un attempt viejo dejó rastro")
	}
}

// test_stale_attempt_cannot_fail_the_current_one
func TestStaleAttemptCannotFailTheCurrentOne(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	e.run("j", "n1")
	e.assign("j", "n2")
	e.rejects(meta.CodeStaleAttempt, meta.Fail{JobID: "j", Attempt: 1, ErrorCode: "training_error", Error: "x", At: T0})
	if e.job("j").Status != meta.StatusRunning {
		t.Fatal("un fallo de un attempt viejo afectó al actual")
	}
}

// test_reassigned_running_job_stays_running_and_keeps_first_start
func TestReassignedRunningJobStaysRunningAndKeepsFirstStart(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	e.assign("j", "n1")
	e.ok(meta.Started{JobID: "j", Attempt: 1, At: T0})
	e.assign("j", "n2")
	r := e.do(meta.Started{JobID: "j", Attempt: 2, At: T0.Add(24 * time.Hour)})
	j := r.Job
	if r.Err != nil || j.Status != meta.StatusRunning || j.Attempt != 2 || *j.Worker != "n2" || !j.StartedAt.Equal(T0) {
		t.Fatalf("job tras reasignar: %+v err=%v", j, r.Err)
	}
}

// test_current_attempt_commit_after_reassignment_wins
func TestCurrentAttemptCommitAfterReassignmentWins(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	e.run("j", "n1")
	e.assign("j", "n2")
	r := e.ok(meta.Commit{JobID: "j", Attempt: 2, Artifact: art("models/j/2/model.joblib"), At: T0})
	if r.Job.Status != meta.StatusSucceeded || *r.Job.Worker != "n2" {
		t.Fatalf("%+v", r.Job)
	}
}

// test_failure_records_code_and_blocks_later_commit
func TestFailureRecordsCodeAndBlocksLaterCommit(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	e.run("j", "w1")
	r := e.ok(meta.Fail{JobID: "j", Attempt: 1, ErrorCode: "training_error", Error: "sin datos", At: T0})
	if r.Job.Status != meta.StatusFailed || *r.Job.ErrorCode != "training_error" || !r.Job.FinishedAt.Equal(T0) || *r.Job.Error != "sin datos" {
		t.Fatalf("%+v", r.Job)
	}
	e.rejects(meta.CodeJobAlreadyTerminal, meta.Commit{JobID: "j", Attempt: 1, Artifact: art("k"), At: T0})
	if len(e.s.Models("")) != 0 {
		t.Fatal("un job FAILED dejó un modelo")
	}
}

// test_commit_before_start_is_an_invalid_transition
func TestCommitBeforeStartIsAnInvalidTransition(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	e.assign("j", "w1")
	e.rejects(meta.CodeInvalidTransition, meta.Commit{JobID: "j", Attempt: 1, Artifact: art("k"), At: T0})
	if len(e.s.Models("")) != 0 {
		t.Fatal("un commit antes de started dejó un modelo")
	}
}

// test_two_jobs_of_same_dataset_version_models_and_activate_the_last
func TestTwoJobsOfSameDatasetVersionModelsAndActivateTheLast(t *testing.T) {
	e := newEnv(t)
	e.submit("a")
	e.submit("b")
	e.finish("a", "ka", 0)
	doneB := e.finish("b", "kb", 0)
	ms := e.s.Models("auto-mpg-linear_regression")
	if len(ms) != 2 || ms[0].Version != 1 || ms[1].Version != 2 {
		t.Fatalf("versiones: %+v", ms)
	}
	if ms[0].IsActive || !ms[1].IsActive || ms[1].ID != *doneB.Job.ModelID {
		t.Fatal("debe quedar activo solo el último")
	}
}

// test_add_job_when_cluster_unavailable_has_no_effect: NO se porta a la máquina de
// estados. «Clúster no disponible» es una decisión de Raft (no_quorum / not_leader),
// no de Apply; se cubre en raft (TestIsolatedLeaderCannotCommit) y se cubrirá en
// cmd/meta. Además RAFT.md §11 corrige su premisa: un 503 por propuesta agotada NO
// garantiza que no tuviera efecto.

// test_returned_entities_are_copies
func TestReturnedEntitiesAreCopies(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	r := e.finish("j", "k", 0.5)
	r.Model.Metrics["r2"] = 99.0
	r.Job.Metrics["r2"] = 99.0
	m := e.s.Models("")[0]
	m.Metrics["r2"] = 77.0
	m.Artifact.Replicas[0] = "x"
	if got := e.s.Models("")[0]; got.Metrics["r2"] != 0.5 || got.Artifact.Replicas[0] != "n1" {
		t.Fatalf("modificar lo devuelto cambió el estado: %+v", got)
	}
	if j := e.job("j"); j.Metrics["r2"] != 0.5 {
		t.Fatal("modificar el job devuelto cambió el estado")
	}
}

// --- Nuevos respecto a FakeCluster (filas ★ de RAFT.md §9) ----------------------

// D2: create_job idempotente por id.
func TestCreateJobIsIdempotentBySameBodyAndConflictsOnDifferentBody(t *testing.T) {
	e := newEnv(t)
	body := meta.CreateJob{ID: "j", DatasetID: "d-1", Algorithm: "mlp", Params: map[string]any{"epochs": 10.0}, At: T0}
	first := e.ok(body)
	body.At = T0.Add(time.Hour) // el instante NO forma parte del cuerpo
	again := e.do(body)
	if again.Err != nil || !again.Existing || !again.Job.CreatedAt.Equal(first.Job.CreatedAt) {
		t.Fatalf("mismo id y cuerpo debía devolver el mismo job: %+v", again)
	}
	if len(e.s.Jobs()) != 1 {
		t.Fatal("un reintento creó un segundo job")
	}
	for name, mut := range map[string]meta.CreateJob{
		"algoritmo":  {ID: "j", DatasetID: "d-1", Algorithm: "kmeans", Params: map[string]any{"epochs": 10.0}},
		"params":     {ID: "j", DatasetID: "d-1", Algorithm: "mlp", Params: map[string]any{"epochs": 11.0}},
		"sin params": {ID: "j", DatasetID: "d-1", Algorithm: "mlp"},
	} {
		mut.At = T0
		if r := e.do(mut); r.Err == nil || r.Err.Code != meta.CodeJobIDConflict {
			t.Errorf("%s distinto: %+v", name, r.Err)
		}
	}
	// params ausente y {} son el mismo cuerpo.
	e.ok(meta.CreateJob{ID: "k", DatasetID: "d-1", Algorithm: "mlp", At: T0})
	if r := e.do(meta.CreateJob{ID: "k", DatasetID: "d-1", Algorithm: "mlp", Params: map[string]any{}, At: T0}); r.Err != nil || !r.Existing {
		t.Fatalf("params nil y {} deben ser equivalentes: %+v", r)
	}
}

func TestCreateJobWithUnknownDataset(t *testing.T) {
	e := newEnv(t)
	e.rejects(meta.CodeDatasetNotFound, meta.CreateJob{ID: "j", DatasetID: "nope", Algorithm: "mlp", At: T0})
	if len(e.s.Jobs()) != 0 {
		t.Fatal("se creó un job sin dataset")
	}
}

// PROTOCOLO §4.1 (★): mismo id y cuerpo => el existente; mismo nombre con otro id => 409.
func TestCreateDatasetIdempotenceAndNameUniqueness(t *testing.T) {
	e := newEnv(t)
	same := meta.CreateDataset{ID: "d-1", Name: "auto-mpg", Path: "mpg.csv", Format: "csv", SizeBytes: 8, At: T0.Add(time.Hour)}
	if r := e.do(same); r.Err != nil || !r.Existing {
		t.Fatalf("mismo id y cuerpo: %+v", r)
	}
	e.rejects(meta.CodeDatasetAlreadyExists, meta.CreateDataset{ID: "d-2", Name: "auto-mpg", Path: "x", Format: "csv", At: T0})
	e.rejects(meta.CodeDatasetAlreadyExists, meta.CreateDataset{ID: "d-1", Name: "auto-mpg", Path: "OTRO", Format: "csv", SizeBytes: 8, At: T0})
	if len(e.s.Datasets()) != 1 {
		t.Fatal("datasets duplicados")
	}
}

// ★ started con attempt < 1 (FakeCluster lo aceptaba en un job nunca asignado).
func TestStartedWithAttemptZeroIsStale(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	e.rejects(meta.CodeStaleAttempt, meta.Started{JobID: "j", Attempt: 0, At: T0})
	e.rejects(meta.CodeStaleAttempt, meta.Commit{JobID: "j", Attempt: 0, Artifact: art("k"), At: T0})
	e.rejects(meta.CodeStaleAttempt, meta.Fail{JobID: "j", Attempt: 0, ErrorCode: "training_error", At: T0})
	if e.job("j").Status != meta.StatusPending {
		t.Fatal("un attempt 0 movió el job")
	}
}

// ★ fail idempotente (un worker que perdió la respuesta, F8) y started idempotente.
func TestFailAndStartedAreIdempotent(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	e.run("j", "w1")
	if r := e.do(meta.Started{JobID: "j", Attempt: 1, At: T0.Add(time.Hour)}); r.Err != nil || !r.Existing || !r.Job.StartedAt.Equal(T0) {
		t.Fatalf("started repetido: %+v", r)
	}
	f := meta.Fail{JobID: "j", Attempt: 1, ErrorCode: "runner_crashed", Error: "x", At: T0}
	first := e.ok(f)
	if r := e.do(f); r.Err != nil || !r.Existing || !r.Job.FinishedAt.Equal(*first.Job.FinishedAt) {
		t.Fatalf("fail repetido: %+v", r)
	}
	f.ErrorCode = "training_error"
	e.rejects(meta.CodeJobAlreadyTerminal, f)
}

// ★ assign con from_attempt: reintentable sin saltar attempts (RAFT.md §9).
func TestAssignIsCompareAndSetAndIdempotent(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	a := meta.Assign{JobID: "j", Worker: "n1", FromAttempt: 0, At: T0}
	first := e.ok(a)
	if first.Job.Attempt != 1 {
		t.Fatalf("attempt: %d", first.Job.Attempt)
	}
	if r := e.do(a); r.Err != nil || !r.Existing || r.Job.Attempt != 1 {
		t.Fatalf("reintento de la misma asignación: %+v", r)
	}
	// Otro worker con el mismo from_attempt perdió la carrera.
	e.rejects(meta.CodeStaleAttempt, meta.Assign{JobID: "j", Worker: "n2", FromAttempt: 0, At: T0})
	// Reasignación legítima.
	if r := e.ok(meta.Assign{JobID: "j", Worker: "n2", FromAttempt: 1, At: T0}); r.Job.Attempt != 2 || *r.Job.Worker != "n2" {
		t.Fatalf("%+v", r.Job)
	}
	e.rejects(meta.CodeJobNotFound, meta.Assign{JobID: "nope", Worker: "n1", At: T0})
	// Un job terminado no se asigna (Python: InvalidJobTransition).
	e.run("j", "n2")
	e.ok(meta.Fail{JobID: "j", Attempt: 2, ErrorCode: "worker_lost", At: T0})
	e.rejects(meta.CodeInvalidTransition, meta.Assign{JobID: "j", Worker: "n3", FromAttempt: 2, At: T0})
}

// Un fallo antes de empezar: PENDING -> FAILED es una transición válida del ciclo v1.
func TestFailBeforeStartIsAllowed(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	e.assign("j", "w1")
	r := e.ok(meta.Fail{JobID: "j", Attempt: 1, ErrorCode: "dataset_unavailable", Error: "x", At: T0})
	if r.Job.Status != meta.StatusFailed || r.Job.StartedAt != nil {
		t.Fatalf("%+v", r.Job)
	}
	e.rejects(meta.CodeInvalidCommand, meta.Fail{JobID: "j", Attempt: 1, ErrorCode: "inventado", At: T0})
}

// set_active: rollback a una versión anterior y modelo inexistente.
func TestSetActiveRollbackAndUnknownModel(t *testing.T) {
	e := newEnv(t)
	e.submit("a")
	e.submit("b")
	ma := *e.finish("a", "ka", 0).Job.ModelID
	mb := *e.finish("b", "kb", 0).Job.ModelID
	r := e.ok(meta.SetActive{ModelID: ma}) // rollback
	if r.Existing || !r.Model.IsActive || r.Model.Version != 1 {
		t.Fatalf("%+v", r.Model)
	}
	if m, _ := e.s.Model(mb); m.IsActive {
		t.Fatal("el anterior debe quedar inactivo (un solo activo por nombre)")
	}
	if r := e.ok(meta.SetActive{ModelID: ma}); !r.Existing {
		t.Fatal("activar el ya activo debe ser idempotente")
	}
	e.rejects(meta.CodeModelNotFound, meta.SetActive{ModelID: "nope"})
	// Un entrenamiento nuevo activa SU modelo aunque haya habido rollback.
	e.submit("c")
	mc := *e.finish("c", "kc", 0).Job.ModelID
	if m, _ := e.s.Model(mc); !m.IsActive || m.Version != 3 {
		t.Fatalf("%+v", m)
	}
}

// Las versiones y los activos son independientes por nombre (dataset × algoritmo).
func TestModelNamesAreIndependent(t *testing.T) {
	e := newEnv(t)
	e.ok(meta.CreateDataset{ID: "d-2", Name: "otro", Path: "o.csv", Format: "csv", At: T0})
	e.submit("a")
	e.ok(meta.CreateJob{ID: "b", DatasetID: "d-2", Algorithm: "linear_regression", At: T0})
	e.ok(meta.CreateJob{ID: "c", DatasetID: "d-1", Algorithm: "mlp", At: T0})
	for _, id := range []string{"a", "b", "c"} {
		e.finish(id, "k"+id, 0)
	}
	for _, m := range e.s.Models("") {
		if m.Version != 1 || !m.IsActive {
			t.Fatalf("%s: versión %d activo=%v", m.Name, m.Version, m.IsActive)
		}
	}
	if len(e.s.Models("otro-linear_regression")) != 1 || len(e.s.Models("nada")) != 0 {
		t.Fatal("filtro por nombre")
	}
}

func TestMalformedAndUnknownCommandsAreRejectedWithoutEffect(t *testing.T) {
	e := newEnv(t)
	before := string(e.s.Dump())
	for _, raw := range []string{"", "no es json", `{"type":"nope","body":{}}`, `{"type":"create_job","body":"x"}`, `{"type":"create_job","body":{}}`} {
		e.idx++
		r, _ := e.s.Apply(e.idx, []byte(raw)).(meta.Result)
		if r.Err == nil || r.Err.Code != meta.CodeInvalidCommand {
			t.Errorf("%q: %+v", raw, r.Err)
		}
	}
	if string(e.s.Dump()) != before {
		t.Fatal("un comando inválido cambió el estado")
	}
	if _, err := meta.Encode(struct{}{}); err == nil {
		t.Fatal("Encode debía rechazar un tipo desconocido")
	}
}

// Un job SUCCEEDED es terminal: no puede pasar a FAILED, ni perder su modelo.
func TestSucceededJobCannotFail(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	e.finish("j", "k", 0)
	e.rejects(meta.CodeJobAlreadyTerminal, meta.Fail{JobID: "j", Attempt: 1, ErrorCode: "training_error", Error: "x", At: T0})
	if j := e.job("j"); j.Status != meta.StatusSucceeded || j.ModelID == nil {
		t.Fatalf("el job terminal cambió: %+v", j)
	}
}
