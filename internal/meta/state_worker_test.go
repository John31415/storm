package meta_test

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/John31415/storm/internal/meta"
)

// Tests del Bloque 3 (docs/WORKERS.md §9). Se escribieron ANTES que la lógica.
// Cada test indica el invariante (W1…W8) que intenta falsar.

func (e *env) reg(node, nonce string) meta.Result {
	e.t.Helper()
	return e.do(meta.Register{NodeID: node, Addr: node + ":7003", CPUs: 2, Slots: 1, Nonce: nonce, At: T0})
}

func (e *env) worker(node string) meta.Worker {
	e.t.Helper()
	w, ok := e.s.Worker(node)
	if !ok {
		e.t.Fatalf("worker %s no existe", node)
	}
	return w
}

// W1: la incarnation de un node_id crece de uno en uno y es independiente por nodo.
func TestRegisterAssignsMonotonicIncarnation(t *testing.T) {
	e := newEnv(t)
	if w := e.register("n1"); w.Incarnation != 1 || w.Status != meta.WorkerAlive {
		t.Fatalf("primer registro: %+v", w)
	}
	if w := e.register("n1"); w.Incarnation != 2 {
		t.Fatalf("segundo registro de n1: %+v", w)
	}
	if w := e.register("n2"); w.Incarnation != 1 {
		t.Fatalf("n2 tiene su propio contador: %+v", w)
	}
	if got := e.s.Incarnation("n1"); got != 2 {
		t.Fatalf("contador de n1 = %d", got)
	}
}

// W1 + F9: un register duplicado o retrasado NO sube la incarnation de un worker vivo.
func TestRegisterIsIdempotentByNonce(t *testing.T) {
	e := newEnv(t)
	a := e.reg("n1", "x")
	if a.Err != nil || a.Existing || a.Worker.Incarnation != 1 {
		t.Fatalf("%+v", a)
	}
	b := e.reg("n1", "x")
	if b.Err != nil || !b.Existing || b.Worker.Incarnation != 1 {
		t.Fatalf("el duplicado debía devolver la misma incarnation: %+v", b)
	}
	if c := e.reg("n1", "y"); c.Err != nil || c.Worker.Incarnation != 2 {
		t.Fatalf("nonce nuevo = incarnation nueva: %+v", c)
	}
	// El duplicado tardío del PRIMER register llega después del segundo: no resucita nada.
	e.rejects(meta.CodeStaleIncarnation, meta.Register{NodeID: "n1", Addr: "a", CPUs: 2, Slots: 1, Nonce: "x", At: T0})
	if got := e.s.Incarnation("n1"); got != 2 {
		t.Fatalf("el duplicado tardío cambió el contador: %d", got)
	}
}

func TestRegisterValidation(t *testing.T) {
	e := newEnv(t)
	for _, c := range []meta.Register{
		{NodeID: "", Nonce: "x", CPUs: 2, Slots: 1},
		{NodeID: "n1", Nonce: "", CPUs: 2, Slots: 1},
		{NodeID: "n1", Nonce: "x", CPUs: 0, Slots: 1},
		{NodeID: "n1", Nonce: "x", CPUs: 2, Slots: 0},
	} {
		c.At = T0
		e.rejects(meta.CodeInvalidCommand, c)
	}
	if len(e.s.Workers()) != 0 {
		t.Fatal("un register inválido creó un worker")
	}
}

// W1: retirar un worker NO reinicia su contador, y el register duplicado de una
// incarnation ya retirada no la resucita (si no, un zombi volvería a ser válido).
func TestIncarnationSurvivesRetire(t *testing.T) {
	e := newEnv(t)
	e.reg("n1", "a")
	e.ok(meta.ExpireWorker{NodeID: "n1", Incarnation: 1, At: T0})
	e.ok(meta.RetireWorker{NodeID: "n1", Incarnation: 1})
	if _, ok := e.s.Worker("n1"); ok {
		t.Fatal("el worker retirado sigue en la lista")
	}
	if w := e.reg("n1", "b").Worker; w.Incarnation != 2 {
		t.Fatalf("tras retirar, la incarnation debía continuar en 2: %+v", w)
	}
	e.ok(meta.ExpireWorker{NodeID: "n1", Incarnation: 2, At: T0})
	e.ok(meta.RetireWorker{NodeID: "n1", Incarnation: 2})
	e.rejects(meta.CodeStaleIncarnation, meta.Register{NodeID: "n1", Addr: "a", CPUs: 2, Slots: 1, Nonce: "a", At: T0})
	e.rejects(meta.CodeStaleIncarnation, meta.Register{NodeID: "n1", Addr: "a", CPUs: 2, Slots: 1, Nonce: "b", At: T0})
	if w := e.reg("n1", "c").Worker; w.Incarnation != 3 {
		t.Fatalf("incarnation tras dos retiros: %+v", w)
	}
}

// Un timeout es sospecha (WORKERS.md §7): expirar es un CAS sobre la incarnation.
func TestExpireWorkerIsCASOnIncarnation(t *testing.T) {
	e := newEnv(t)
	e.reg("n1", "a")
	e.reg("n1", "b") // el worker se re-registró: incarnation 2
	e.rejects(meta.CodeStaleIncarnation, meta.ExpireWorker{NodeID: "n1", Incarnation: 1, At: T0})
	if w := e.worker("n1"); w.Status != meta.WorkerAlive || w.Incarnation != 2 {
		t.Fatalf("una expiración obsoleta mató a la incarnation vigente: %+v", w)
	}
	at := T0.Add(7 * time.Second)
	r := e.ok(meta.ExpireWorker{NodeID: "n1", Incarnation: 2, At: at})
	if r.Worker.Status != meta.WorkerDead || r.Worker.DeadAt == nil || !r.Worker.DeadAt.Equal(at) {
		t.Fatalf("%+v", r.Worker)
	}
	if again := e.do(meta.ExpireWorker{NodeID: "n1", Incarnation: 2, At: at.Add(time.Hour)}); again.Err != nil || !again.Existing || !again.Worker.DeadAt.Equal(at) {
		t.Fatalf("expirar dos veces: %+v", again)
	}
	e.rejects(meta.CodeWorkerNotFound, meta.ExpireWorker{NodeID: "nadie", Incarnation: 1, At: T0})
}

func TestRetireOnlyDeadWorkerWithMatchingIncarnation(t *testing.T) {
	e := newEnv(t)
	e.reg("n1", "a")
	e.rejects(meta.CodeInvalidTransition, meta.RetireWorker{NodeID: "n1", Incarnation: 1})
	e.ok(meta.ExpireWorker{NodeID: "n1", Incarnation: 1, At: T0})
	e.rejects(meta.CodeStaleIncarnation, meta.RetireWorker{NodeID: "n1", Incarnation: 7})
	e.ok(meta.RetireWorker{NodeID: "n1", Incarnation: 1})
	if r := e.do(meta.RetireWorker{NodeID: "n1", Incarnation: 1}); r.Err != nil || !r.Existing {
		t.Fatalf("retirar dos veces debía ser idempotente: %+v", r)
	}
}

// W3: solo se asigna a un worker ALIVE con la incarnation indicada.
func TestAssignRejectsUnknownStaleAndDeadWorkers(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	// Sin incarnation (0) el comando es inválido. Se aplica en crudo: e.do la rellenaría.
	raw, _ := meta.Encode(meta.Assign{JobID: "j", Worker: "n1", FromAttempt: 0, WorkerIncarnation: 0, At: T0})
	if r := e.s.Apply(9999, raw).(meta.Result); r.Err == nil || r.Err.Code != meta.CodeInvalidCommand {
		t.Fatalf("assign sin incarnation: %+v", r.Err)
	}
	e.rejects(meta.CodeWorkerNotFound, meta.Assign{JobID: "j", Worker: "n1", FromAttempt: 0, WorkerIncarnation: 1, At: T0})
	e.reg("n1", "a")
	e.rejects(meta.CodeStaleIncarnation, meta.Assign{JobID: "j", Worker: "n1", FromAttempt: 0, WorkerIncarnation: 9, At: T0})
	e.ok(meta.ExpireWorker{NodeID: "n1", Incarnation: 1, At: T0})
	e.rejects(meta.CodeWorkerNotAlive, meta.Assign{JobID: "j", Worker: "n1", FromAttempt: 0, WorkerIncarnation: 1, At: T0})
	if j := e.job("j"); j.Attempt != 0 || j.Worker != nil {
		t.Fatalf("una asignación rechazada cambió el job: %+v", j)
	}
	e.reg("n1", "b")
	r := e.ok(meta.Assign{JobID: "j", Worker: "n1", FromAttempt: 0, WorkerIncarnation: 2, At: T0})
	if r.Job.Attempt != 1 || r.Job.WorkerIncarnation != 2 || *r.Job.Worker != "n1" {
		t.Fatalf("%+v", r.Job)
	}
}

// W3: expire y assign en cualquier orden. Si expire gana, assign se rechaza; si
// assign gana, el job queda con una asignación que ya no es válida (el scheduler la
// verá como «esperando» y la reasignará con attempt+1).
func TestAssignAndExpireInBothOrders(t *testing.T) {
	e := newEnv(t)
	e.submit("a")
	e.submit("b")
	e.reg("n1", "x")
	e.ok(meta.Assign{JobID: "a", Worker: "n1", FromAttempt: 0, WorkerIncarnation: 1, At: T0})
	if e.s.Waiting() != 1 { // solo b
		t.Fatalf("esperando=%d, esperaba 1", e.s.Waiting())
	}
	e.ok(meta.ExpireWorker{NodeID: "n1", Incarnation: 1, At: T0})
	if e.s.Waiting() != 2 { // a perdió su asignación válida
		t.Fatalf("tras expirar: esperando=%d, esperaba 2", e.s.Waiting())
	}
	e.rejects(meta.CodeWorkerNotAlive, meta.Assign{JobID: "b", Worker: "n1", FromAttempt: 0, WorkerIncarnation: 1, At: T0})
	e.reg("n2", "y")
	r := e.ok(meta.Assign{JobID: "a", Worker: "n2", FromAttempt: 1, WorkerIncarnation: 1, At: T0})
	if r.Job.Attempt != 2 || *r.Job.Worker != "n2" {
		t.Fatalf("reasignación: %+v", r.Job)
	}
	if e.s.Waiting() != 1 {
		t.Fatalf("esperando=%d, esperaba 1", e.s.Waiting())
	}
}

func TestAssignRetryIsIdempotentIncludingIncarnation(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	e.reg("n1", "x")
	cmd := meta.Assign{JobID: "j", Worker: "n1", FromAttempt: 0, WorkerIncarnation: 1, At: T0}
	e.ok(cmd)
	if r := e.do(cmd); r.Err != nil || !r.Existing || r.Job.Attempt != 1 {
		t.Fatalf("reintento de la misma asignación: %+v", r)
	}
	e.reg("n1", "z") // el worker se re-registró (incarnation 2)
	// Un reintento con la incarnation vieja ya no coincide con el worker, pero sigue
	// siendo la misma asignación que ya está aplicada: sigue siendo idempotente.
	if r := e.do(cmd); r.Err != nil || !r.Existing {
		t.Fatalf("reintento tras re-registro: %+v", r)
	}
	// Reasignar al mismo worker con su incarnation nueva sí es una asignación distinta.
	r := e.ok(meta.Assign{JobID: "j", Worker: "n1", FromAttempt: 1, WorkerIncarnation: 2, At: T0})
	if r.Job.Attempt != 2 || r.Job.WorkerIncarnation != 2 {
		t.Fatalf("%+v", r.Job)
	}
}

func (e *env) runningOn(job, worker string) (inc int) {
	e.t.Helper()
	w, ok := e.s.Worker(worker)
	if !ok || w.Status != meta.WorkerAlive {
		w = e.register(worker)
	}
	e.ok(meta.Assign{JobID: job, Worker: worker, FromAttempt: e.job(job).Attempt, WorkerIncarnation: w.Incarnation, At: T0})
	e.ok(meta.Started{JobID: job, Attempt: e.job(job).Attempt, NodeID: worker, Incarnation: w.Incarnation, At: T0})
	return w.Incarnation
}

// W2: un worker zombi (incarnation vieja) no puede mutar el job aunque su attempt
// siga siendo el actual.
func TestCommitFromStaleIncarnationRejected(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	inc := e.runningOn("j", "n1")
	e.reg("n1", "reinicio") // n1 se reinicia: incarnation 2. El proceso viejo sigue vivo.
	zombie := func(cmd any) { e.rejects(meta.CodeStaleIncarnation, cmd) }
	zombie(meta.Commit{JobID: "j", Attempt: 1, NodeID: "n1", Incarnation: inc, Artifact: art("k"), At: T0})
	zombie(meta.Fail{JobID: "j", Attempt: 1, NodeID: "n1", Incarnation: inc, ErrorCode: "training_error", At: T0})
	if j := e.job("j"); j.Status != meta.StatusRunning || j.ModelID != nil {
		t.Fatalf("el zombi cambió el job: %+v", j)
	}
	if len(e.s.Models("")) != 0 {
		t.Fatal("el zombi dejó un modelo")
	}
	// Ni siquiera la incarnation nueva puede actuar sobre un job asignado a la vieja.
	e.rejects(meta.CodeStaleIncarnation, meta.Commit{JobID: "j", Attempt: 1, NodeID: "n1", Incarnation: 2, Artifact: art("k"), At: T0})
	// Tras reasignar, el attempt viejo queda fencing por attempt (la otra mitad de W2).
	e.reg("n2", "a")
	e.ok(meta.Assign{JobID: "j", Worker: "n2", FromAttempt: 1, WorkerIncarnation: 1, At: T0})
	e.rejects(meta.CodeStaleAttempt, meta.Commit{JobID: "j", Attempt: 1, NodeID: "n1", Incarnation: inc, Artifact: art("k"), At: T0})
	e.ok(meta.Started{JobID: "j", Attempt: 2, NodeID: "n2", Incarnation: 1, At: T0})
	e.ok(meta.Commit{JobID: "j", Attempt: 2, NodeID: "n2", Incarnation: 1, Artifact: art("models/j/2/model.joblib"), At: T0})
	if n := len(e.s.Models("")); n != 1 {
		t.Fatalf("%d modelos, esperaba exactamente 1", n)
	}
}

// W2: un worker expirado (DEAD) con la MISMA incarnation tampoco puede actuar:
// debe re-registrarse. Distinto código que una incarnation vieja.
func TestCommitFromDeadWorkerSameIncarnationRejected(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	inc := e.runningOn("j", "n1")
	e.ok(meta.ExpireWorker{NodeID: "n1", Incarnation: inc, At: T0})
	e.rejects(meta.CodeWorkerNotAlive, meta.Commit{JobID: "j", Attempt: 1, NodeID: "n1", Incarnation: inc, Artifact: art("k"), At: T0})
	e.rejects(meta.CodeWorkerNotAlive, meta.Fail{JobID: "j", Attempt: 1, NodeID: "n1", Incarnation: inc, ErrorCode: "training_error", At: T0})
	if j := e.job("j"); j.Status != meta.StatusRunning {
		t.Fatalf("%+v", j)
	}
}

// W2: otro worker, aunque conozca el attempt, no puede mutar un job que no es suyo.
func TestCommitFromAnotherNodeRejected(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	e.runningOn("j", "n1")
	e.reg("n2", "a")
	e.rejects(meta.CodeStaleAttempt, meta.Commit{JobID: "j", Attempt: 1, NodeID: "n2", Incarnation: 1, Artifact: art("k"), At: T0})
	e.rejects(meta.CodeStaleIncarnation, meta.Started{JobID: "j", Attempt: 1, NodeID: "n1", Incarnation: 0, At: T0})
}

// Un commit ya aplicado se puede reintentar aunque el worker haya sido expirado
// después: el reintento es idempotente y no debe parecer un fallo (F8).
func TestIdempotentCommitRetrySurvivesWorkerExpiry(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	inc := e.runningOn("j", "n1")
	cmd := meta.Commit{JobID: "j", Attempt: 1, NodeID: "n1", Incarnation: inc, Artifact: art("k"), At: T0}
	e.ok(cmd)
	e.ok(meta.ExpireWorker{NodeID: "n1", Incarnation: inc, At: T0})
	if r := e.do(cmd); r.Err != nil || !r.Existing {
		t.Fatalf("reintento del commit tras expirar: %+v", r)
	}
}

// El abandono lo propone el líder (sin identidad de worker) y respeta el fencing.
func TestAbandon(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	e.runningOn("j", "n1")
	e.rejects(meta.CodeStaleAttempt, meta.Abandon{JobID: "j", Attempt: 2, ErrorCode: "worker_lost", At: T0})
	e.rejects(meta.CodeInvalidCommand, meta.Abandon{JobID: "j", Attempt: 1, ErrorCode: "training_error", At: T0})
	at := T0.Add(time.Minute)
	r := e.ok(meta.Abandon{JobID: "j", Attempt: 1, ErrorCode: "worker_lost", Error: "lease vencido", At: at})
	if r.Job.Status != meta.StatusFailed || *r.Job.ErrorCode != "worker_lost" || !r.Job.FinishedAt.Equal(at) || r.Job.ModelID != nil {
		t.Fatalf("%+v", r.Job)
	}
	if again := e.do(meta.Abandon{JobID: "j", Attempt: 1, ErrorCode: "worker_lost", At: at.Add(time.Hour)}); again.Err != nil || !again.Existing {
		t.Fatalf("abandono repetido: %+v", again)
	}
	e.rejects(meta.CodeJobAlreadyTerminal, meta.Abandon{JobID: "j", Attempt: 1, ErrorCode: "max_attempts_exceeded", At: at})
	e.submit("k") // job nunca asignado: no hay attempt que abandonar
	e.rejects(meta.CodeStaleAttempt, meta.Abandon{JobID: "k", Attempt: 0, ErrorCode: "worker_lost", At: at})
	e.rejects(meta.CodeJobNotFound, meta.Abandon{JobID: "nope", Attempt: 1, ErrorCode: "worker_lost", At: at})
	e.submit("l") // asignado pero nunca arrancó: también se puede abandonar
	e.reg("n2", "a")
	e.ok(meta.Assign{JobID: "l", Worker: "n2", FromAttempt: 0, WorkerIncarnation: 1, At: T0})
	if r := e.ok(meta.Abandon{JobID: "l", Attempt: 1, ErrorCode: "max_attempts_exceeded", At: at}); r.Job.Status != meta.StatusFailed {
		t.Fatalf("%+v", r.Job)
	}
}

// W6: la cola de espera tiene tope; reintentar un job ya admitido no consume cola.
func TestCreateJobQueueFull(t *testing.T) {
	e := newEnv(t)
	mk := func(id string) meta.CreateJob {
		return meta.CreateJob{ID: id, DatasetID: "d-1", Algorithm: "linear_regression", MaxQueue: 2, At: T0}
	}
	e.ok(mk("a"))
	e.ok(mk("b"))
	e.rejects(meta.CodeQueueFull, mk("c"))
	if _, ok := e.s.Job("c"); ok {
		t.Fatal("un job rechazado por cola llena existe")
	}
	if r := e.do(mk("a")); r.Err != nil || !r.Existing { // W6: reintento con la cola llena
		t.Fatalf("el reintento de un job admitido debía devolver el existente: %+v", r)
	}
	bad := mk("a")
	bad.Algorithm = "mlp"
	e.rejects(meta.CodeJobIDConflict, bad)
	e.rejects(meta.CodeDatasetNotFound, meta.CreateJob{ID: "z", DatasetID: "nope", Algorithm: "mlp", MaxQueue: 2, At: T0})

	e.reg("n1", "x")
	e.ok(meta.Assign{JobID: "a", Worker: "n1", FromAttempt: 0, WorkerIncarnation: 1, At: T0}) // a deja la cola
	e.ok(mk("c"))
	e.rejects(meta.CodeQueueFull, mk("d"))
	e.ok(meta.ExpireWorker{NodeID: "n1", Incarnation: 1, At: T0}) // a vuelve a la cola: 3 esperando
	e.rejects(meta.CodeQueueFull, mk("e"))
	// Sin tope (MaxQueue = 0), la admisión no se limita.
	e.ok(meta.CreateJob{ID: "f", DatasetID: "d-1", Algorithm: "mlp", At: T0})
}

func TestDumpIncludesWorkersAndCounters(t *testing.T) {
	e := newEnv(t)
	e.reg("n1", "a")
	d := e.s.Dump()
	for _, want := range []string{`"workers"`, `"incarnations"`, `"nonces"`, `"n1"`} {
		if !bytes.Contains(d, []byte(want)) {
			t.Fatalf("Dump no incluye %s: %s", want, d)
		}
	}
}

// W2/W5: expiraciones FALSAS (el worker sigue vivo) y commits de zombis mezclados al
// azar. Una sospecha falsa solo cuesta trabajo repetido: nunca un modelo duplicado ni
// un commit de un attempt que no era el actual. 50 semillas, invariantes tras cada paso.
func TestFalseExpiryCostsOnlyRework(t *testing.T) {
	nSeeds := int64(50)
	if testing.Short() {
		nSeeds = 15
	}
	accepted, zombies, reassigned := 0, 0, 0
	for seed := int64(1); seed <= nSeeds; seed++ {
		r := rand.New(rand.NewSource(seed))
		e := newEnv(t)
		workers := []string{"n1", "n2", "n3"}
		for _, w := range workers {
			e.register(w)
		}
		jobs := []string{"j1", "j2", "j3", "j4"}
		for _, j := range jobs {
			e.submit(j)
		}
		type seen struct {
			node string
			inc  int
			att  int
		}
		var history []seen // identidades vistas: también las viejas, para los zombis
		for step := 0; step < 300; step++ {
			j := jobs[r.Intn(len(jobs))]
			cur := e.job(j)
			switch r.Intn(6) {
			case 0: // expiración falsa de un worker cualquiera (puede estar vivo)
				w := workers[r.Intn(3)]
				e.do(meta.ExpireWorker{NodeID: w, Incarnation: e.worker(w).Incarnation, At: T0})
			case 1: // re-registro
				e.register(workers[r.Intn(3)])
			case 2: // asignar o reasignar a un worker vivo
				if cur.Status != meta.StatusPending && cur.Status != meta.StatusRunning {
					continue
				}
				w := workers[r.Intn(3)]
				ws := e.worker(w)
				if ws.Status != meta.WorkerAlive {
					continue
				}
				res := e.do(meta.Assign{JobID: j, Worker: w, FromAttempt: cur.Attempt, WorkerIncarnation: ws.Incarnation, At: T0})
				if res.Err == nil && !res.Existing {
					history = append(history, seen{w, ws.Incarnation, res.Job.Attempt})
					if res.Job.Attempt > 1 {
						reassigned++
					}
				}
			case 3: // el worker actual arranca
				if n, inc := e.holder(j); n != "" {
					e.do(meta.Started{JobID: j, Attempt: cur.Attempt, NodeID: n, Incarnation: inc, At: T0})
				}
			case 4, 5: // commit: del actual o de un zombi cualquiera del historial
				var h seen
				if len(history) > 0 && r.Intn(2) == 0 {
					h = history[r.Intn(len(history))]
				} else if n, inc := e.holder(j); n != "" {
					h = seen{n, inc, cur.Attempt}
				} else {
					continue
				}
				before := e.job(j)
				res := e.do(meta.Commit{JobID: j, Attempt: h.att, NodeID: h.node, Incarnation: h.inc,
					Artifact: art(fmt.Sprintf("models/%s/%d/m", j, h.att)), At: T0})
				if res.Err == nil && !res.Existing {
					accepted++
					if h.att != before.Attempt {
						t.Fatalf("[seed %d] W2: se aceptó un commit del attempt %d con el job en el attempt %d", seed, h.att, before.Attempt)
					}
				} else if res.Err != nil && h.att != before.Attempt {
					zombies++
				}
			}
		}
		if err := e.s.CheckInvariants(); err != nil {
			t.Fatalf("[seed %d] %v", seed, err)
		}
		perJob := map[string]int{}
		for _, m := range e.s.Models("") {
			perJob[m.JobID]++
			if perJob[m.JobID] > 1 {
				t.Fatalf("[seed %d] W5: el job %s tiene más de un modelo", seed, m.JobID)
			}
		}
	}
	t.Logf("commits aceptados=%d, rechazados de attempts viejos=%d, reasignaciones=%d", accepted, zombies, reassigned)
	if accepted < 20 || zombies < 20 || reassigned < 20 {
		t.Fatalf("el generador no ejercita el escenario: aceptados=%d zombis=%d reasignaciones=%d", accepted, zombies, reassigned)
	}
}

// W8: la misma historia de comandos da el mismo estado en cualquier réplica.
func TestStateMachineDeterministicWithWorkers(t *testing.T) {
	for seed := int64(1); seed <= 20; seed++ {
		ops := genOps(seed, 300)
		a, b := meta.NewState(), meta.NewState()
		applyAll(t, a, ops)
		applyAll(t, b, ops)
		if !bytes.Equal(a.Dump(), b.Dump()) {
			t.Fatalf("[seed %d] dos réplicas divergen", seed)
		}
		if a.Incarnation("w1")+a.Incarnation("w2")+a.Incarnation("w3") < 3 {
			t.Fatalf("[seed %d] el generador no registró los workers", seed)
		}
	}
}
