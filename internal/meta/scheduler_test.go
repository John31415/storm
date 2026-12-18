package meta_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/John31415/storm/internal/clock"
	"github.com/John31415/storm/internal/meta"
)

// Tests del scheduler del líder (docs/WORKERS.md §5, §9). Se escribieron ANTES que la
// lógica. Usan una réplica directa (sin Raft) y un reloj manual: la historia es
// determinista. La integración con Raft real y simnet va en replicated_scheduler_test.go.

// directBackend aplica cada comando directamente a un State (réplica de un solo nodo).
type directBackend struct {
	mu        sync.Mutex
	state     *meta.State
	idx       *uint64
	readErr   error
	proposals int
}

func (b *directBackend) Propose(ctx context.Context, data []byte) (any, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	*b.idx++
	b.proposals++
	return b.state.Apply(*b.idx, data), nil
}

func (b *directBackend) Read(ctx context.Context, fn func()) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.readErr != nil {
		return b.readErr
	}
	fn()
	return nil
}

type schedEnv struct {
	*env
	clk  *clock.Manual
	be   *directBackend
	live *meta.Liveness
	sc   *meta.Scheduler
	term uint64
	cfg  meta.WorkerSettings
	seq  int
}

func newSchedEnv(t *testing.T, mut func(*meta.WorkerSettings)) *schedEnv {
	t.Helper()
	e := newEnv(t)
	cfg := meta.DefaultWorkerSettings()
	if mut != nil {
		mut(&cfg)
	}
	se := &schedEnv{env: e, clk: clock.NewManual(T0), live: meta.NewLiveness(), term: 1, cfg: cfg}
	se.be = &directBackend{state: e.s, idx: &e.idx}
	se.sc = &meta.Scheduler{Rep: se.be, State: e.s, Clock: se.clk, Live: se.live, Cfg: cfg,
		Term: func() uint64 { return se.term }, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	return se
}

// reg registra un worker con `slots` slots (el env.register de state_test usa 1).
func (se *schedEnv) reg(node string, slots int) meta.Worker {
	se.t.Helper()
	se.seq++
	return *se.ok(meta.Register{NodeID: node, Addr: node + ":7003", CPUs: 2, Slots: slots,
		Nonce: fmt.Sprintf("%s-s%d", node, se.seq), At: se.clk.Now()}).Worker
}

func (se *schedEnv) tick() meta.TickReport {
	se.t.Helper()
	return se.sc.Tick(context.Background())
}

func (se *schedEnv) beat(nodes ...string) {
	for _, n := range nodes {
		se.live.Beat(n, se.clk.Now(), nil)
	}
}

// pass avanza el reloj de segundo en segundo durante d, con latidos de `alive` en cada paso.
func (se *schedEnv) pass(d time.Duration, alive ...string) {
	for el := time.Duration(0); el < d; el += time.Second {
		step := time.Second
		if d-el < step {
			step = d - el
		}
		se.clk.Advance(step)
		se.beat(alive...)
	}
}

func (se *schedEnv) holderOf(job string) string { n, _ := se.holder(job); return n }

func (se *schedEnv) finish(job string) {
	se.t.Helper()
	se.ok(meta.Started{JobID: job, Attempt: se.job(job).Attempt, At: se.clk.Now()})
	se.ok(meta.Commit{JobID: job, Attempt: se.job(job).Attempt, Artifact: art("models/" + job + "/m"), At: se.clk.Now()})
}

// W9: política «menos carga primero», empate por node_id.
func TestSchedulerLeastLoadedFirst(t *testing.T) {
	se := newSchedEnv(t, nil)
	for _, n := range []string{"n1", "n2", "n3"} {
		se.reg(n, 2)
	}
	for _, j := range []string{"j1", "j2", "j3", "j4"} {
		se.submit(j)
	}
	if r := se.tick(); r.Assigned != 4 || r.Err != nil {
		t.Fatalf("%+v", r)
	}
	want := map[string]string{"j1": "n1", "j2": "n2", "j3": "n3", "j4": "n1"}
	for j, w := range want {
		if got := se.holderOf(j); got != w {
			t.Errorf("%s asignado a %s, esperaba %s", j, got, w)
		}
	}
}

// W9: nunca más jobs que slots; el excedente espera y entra al liberarse un slot.
func TestSchedulerRespectsSlots(t *testing.T) {
	se := newSchedEnv(t, nil)
	se.reg("n1", 1)
	se.reg("n2", 1)
	for _, j := range []string{"j1", "j2", "j3"} {
		se.submit(j)
	}
	if r := se.tick(); r.Assigned != 2 {
		t.Fatalf("%+v", r)
	}
	if j := se.job("j3"); j.Attempt != 0 || j.Worker != nil {
		t.Fatalf("j3 debía esperar: %+v", j)
	}
	if r := se.tick(); r.Assigned != 0 {
		t.Fatalf("sin slots libres no se asigna: %+v", r)
	}
	se.finish("j1") // libera el slot de n1
	if r := se.tick(); r.Assigned != 1 || se.holderOf("j3") != "n1" {
		t.Fatalf("j3 debía ir a n1: %+v holder=%s", r, se.holderOf("j3"))
	}
}

// W3: un worker muerto no recibe jobs.
func TestSchedulerNeverAssignsToDeadWorker(t *testing.T) {
	se := newSchedEnv(t, nil)
	se.reg("n1", 2)
	se.reg("n2", 2)
	se.ok(meta.ExpireWorker{NodeID: "n1", Incarnation: 1, At: se.clk.Now()})
	se.submit("j1")
	se.submit("j2")
	se.tick()
	if se.holderOf("j1") != "n2" || se.holderOf("j2") != "n2" {
		t.Fatalf("holders: %s %s", se.holderOf("j1"), se.holderOf("j2"))
	}
}

// Un worker que deja de latir se sospecha al pasar el lease (no antes) y sus jobs se
// reasignan con attempt+1 conservando el primer started_at.
func TestSchedulerExpiresSilentWorkerAndReassigns(t *testing.T) {
	se := newSchedEnv(t, nil)
	se.reg("n1", 1)
	se.reg("n2", 1)
	se.submit("j1")
	se.tick()
	if se.holderOf("j1") != "n1" {
		t.Fatal("j1 debía ir a n1")
	}
	se.ok(meta.Started{JobID: "j1", Attempt: 1, At: se.clk.Now()})
	first := *se.job("j1").StartedAt

	se.pass(6*time.Second, "n2") // n1 calla 6 s < lease (7 s)
	if r := se.tick(); r.Expired != 0 {
		t.Fatalf("expiró antes del lease: %+v", r)
	}
	se.pass(1500*time.Millisecond, "n2") // 7,5 s
	r := se.tick()
	if r.Expired != 1 || r.Assigned != 1 {
		t.Fatalf("%+v", r)
	}
	if w := se.worker("n1"); w.Status != meta.WorkerDead {
		t.Fatalf("n1: %+v", w)
	}
	j := se.job("j1")
	if j.Attempt != 2 || *j.Worker != "n2" || j.Status != meta.StatusRunning || !j.StartedAt.Equal(first) {
		t.Fatalf("reasignación: %+v", j)
	}
}

// W7: un líder nuevo concede gracia. El tiempo sin latidos durante una elección no
// cuenta, así que no hace falta inflar el lease para tolerarla.
func TestNewLeaderGivesGraceToAllWorkers(t *testing.T) {
	se := newSchedEnv(t, nil)
	se.term = 5
	se.reg("n1", 1)
	se.reg("n2", 1)
	if r := se.tick(); !r.Graced || r.Expired != 0 {
		t.Fatalf("primer tick como líder: %+v", r)
	}
	se.clk.Advance(30 * time.Second) // «elección larga»: nadie pudo latir
	se.term = 6                      // otro mandato: este nodo es líder nuevo
	if r := se.tick(); !r.Graced || r.Expired != 0 {
		t.Fatalf("un líder nuevo debe conceder gracia: %+v", r)
	}
	se.pass(8 * time.Second) // ahora sí: 8 s sin latidos con el mismo líder
	if r := se.tick(); r.Graced || r.Expired != 2 {
		t.Fatalf("pasada la gracia, la sospecha vuelve: %+v", r)
	}
}

// Contraste de W7: con el MISMO mandato, 30 s de silencio sí expiran.
func TestSameLeaderExpiresAfterLongSilence(t *testing.T) {
	se := newSchedEnv(t, nil)
	se.reg("n1", 1)
	se.tick()
	se.clk.Advance(30 * time.Second)
	if r := se.tick(); r.Graced || r.Expired != 1 {
		t.Fatalf("%+v", r)
	}
}

// W4: al agotar los attempts por pérdida de workers, el job queda FAILED worker_lost.
func TestSchedulerStopsAtMaxAttempts(t *testing.T) {
	se := newSchedEnv(t, func(c *meta.WorkerSettings) { c.MaxAttempts = 2 })
	se.reg("n1", 1)
	se.reg("n2", 1)
	se.submit("j1")
	se.tick() // attempt 1 → n1
	se.pass(7500*time.Millisecond, "n2")
	se.tick() // n1 expira; attempt 2 → n2
	if j := se.job("j1"); j.Attempt != 2 || *j.Worker != "n2" {
		t.Fatalf("%+v", j)
	}
	se.pass(7500 * time.Millisecond) // n2 también calla
	r := se.tick()
	if r.Abandoned != 1 || r.Assigned != 0 {
		t.Fatalf("%+v", r)
	}
	j := se.job("j1")
	if j.Status != meta.StatusFailed || *j.ErrorCode != "worker_lost" || j.Attempt != 2 || j.ModelID != nil {
		t.Fatalf("%+v", j)
	}
}

// Si el worker sigue vivo pero no lista el intento (lease del JOB vencido), se
// reasigna a otro worker: la vida del job y la del worker son señales distintas (H3).
func TestSchedulerReassignsWhenJobLeaseExpiresOnLiveWorker(t *testing.T) {
	se := newSchedEnv(t, nil)
	se.reg("n1", 1)
	se.reg("n2", 1)
	se.submit("j1")
	se.tick()
	se.pass(7500*time.Millisecond, "n1", "n2") // ambos latidan, n1 NO lista j1
	r := se.tick()
	if r.Expired != 0 || r.Assigned != 1 {
		t.Fatalf("%+v", r)
	}
	if j := se.job("j1"); j.Attempt != 2 || *j.Worker != "n2" {
		t.Fatalf("debía pasar a n2 (se evita al que lo perdió): %+v", j)
	}
}

// Con cargas empatadas, el worker que perdió el job NO lo recupera si hay otro candidato
// (sin esto, el desempate por node_id se lo devolvería al que acaba de perderlo).
func TestSchedulerAvoidsWorkerThatLostTheJob(t *testing.T) {
	se := newSchedEnv(t, nil)
	se.reg("n1", 3)
	se.reg("n2", 3)
	se.submit("j1")
	se.tick() // j1 → n1 (empate: node_id menor)
	se.submit("jB")
	se.tick() // jB → n2 (n1 ya tiene carga 1)
	if se.holderOf("j1") != "n1" || se.holderOf("jB") != "n2" {
		t.Fatalf("preparación: %s %s", se.holderOf("j1"), se.holderOf("jB"))
	}
	for i := 0; i < 8; i++ { // n1 late sin listar j1; n2 lista jB: cargas 1 y 1
		se.clk.Advance(time.Second)
		se.beat("n1")
		se.live.Beat("n2", se.clk.Now(), []meta.JobRef{{JobID: "jB", Attempt: 1}})
	}
	if r := se.tick(); r.Assigned != 1 {
		t.Fatalf("%+v", r)
	}
	if j := se.job("j1"); j.Attempt != 2 || *j.Worker != "n2" {
		t.Fatalf("j1 debía pasar a n2, no volver a n1: %+v", j)
	}
}

func TestSchedulerKeepsJobWhileWorkerListsIt(t *testing.T) {
	se := newSchedEnv(t, nil)
	se.reg("n1", 1)
	se.reg("n2", 1)
	se.submit("j1")
	se.tick()
	for i := 0; i < 15; i++ {
		se.clk.Advance(time.Second)
		se.live.Beat("n1", se.clk.Now(), []meta.JobRef{{JobID: "j1", Attempt: 1}})
		se.beat("n2")
		if r := se.tick(); r.Assigned != 0 || r.Expired != 0 || r.Abandoned != 0 {
			t.Fatalf("paso %d: %+v", i, r)
		}
	}
	if j := se.job("j1"); j.Attempt != 1 {
		t.Fatalf("%+v", j)
	}
}

// Con el worker vivo y los attempts agotados no es «worker_lost»: es max_attempts_exceeded.
func TestSchedulerAbandonCodeDependsOnWhoFailed(t *testing.T) {
	se := newSchedEnv(t, func(c *meta.WorkerSettings) { c.MaxAttempts = 1 })
	se.reg("n1", 1)
	se.submit("j1")
	se.tick()
	se.pass(7500*time.Millisecond, "n1")
	if r := se.tick(); r.Abandoned != 1 {
		t.Fatalf("%+v", r)
	}
	if j := se.job("j1"); *j.ErrorCode != "max_attempts_exceeded" {
		t.Fatalf("%+v", j)
	}
}

// Un worker que se reinicia (incarnation nueva) deja huérfanos los jobs de la anterior.
func TestSchedulerReassignsJobsOfReregisteredWorker(t *testing.T) {
	se := newSchedEnv(t, nil)
	se.reg("n1", 1)
	se.reg("n2", 1)
	se.submit("j1")
	se.tick()
	se.ok(meta.Started{JobID: "j1", Attempt: 1, At: se.clk.Now()})
	se.reg("n1", 1) // incarnation 2: el proceso viejo ya no existe
	r := se.tick()
	if r.Assigned != 1 {
		t.Fatalf("%+v", r)
	}
	j := se.job("j1")
	if j.Attempt != 2 || *j.Worker != "n1" || j.WorkerIncarnation != 2 || j.Status != meta.StatusRunning {
		t.Fatalf("%+v", j)
	}
}

func TestSchedulerRetiresLongDeadWorkers(t *testing.T) {
	se := newSchedEnv(t, func(c *meta.WorkerSettings) { c.Retire = 30 * time.Second })
	se.reg("n1", 1)
	se.reg("n2", 1)
	se.ok(meta.ExpireWorker{NodeID: "n1", Incarnation: 1, At: se.clk.Now()})
	se.pass(20*time.Second, "n2")
	if r := se.tick(); r.Retired != 0 {
		t.Fatalf("retiró antes de tiempo: %+v", r)
	}
	se.pass(11*time.Second, "n2")
	if r := se.tick(); r.Retired != 1 {
		t.Fatalf("%+v", r)
	}
	if _, ok := se.s.Worker("n1"); ok || se.s.Incarnation("n1") != 1 {
		t.Fatalf("n1 debe desaparecer conservando su contador")
	}
}

// Dos ticks seguidos no duplican nada: cada comando es un CAS.
func TestSchedulerTickIsIdempotent(t *testing.T) {
	se := newSchedEnv(t, nil)
	se.reg("n1", 2)
	se.submit("j1")
	se.submit("j2")
	se.tick()
	before := se.be.proposals
	if r := se.tick(); r.Assigned+r.Expired+r.Abandoned+r.Retired != 0 || se.be.proposals != before {
		t.Fatalf("segundo tick propuso comandos: %+v", r)
	}
}

func TestSchedulerDoesNothingWhenNotLeader(t *testing.T) {
	se := newSchedEnv(t, nil)
	se.reg("n1", 1)
	se.submit("j1")
	se.be.readErr = errors.New("raft: not leader")
	before := se.be.proposals
	if r := se.tick(); r.Err == nil || se.be.proposals != before {
		t.Fatalf("%+v", r)
	}
	if se.job("j1").Attempt != 0 {
		t.Fatal("un no-líder asignó")
	}
}

func TestSchedulerBatchLimit(t *testing.T) {
	se := newSchedEnv(t, func(c *meta.WorkerSettings) { c.Batch = 2 })
	se.reg("n1", 10)
	for i := 0; i < 5; i++ {
		se.submit(fmt.Sprintf("j%d", i))
	}
	if r := se.tick(); r.Assigned != 2 {
		t.Fatalf("%+v", r)
	}
	if r := se.tick(); r.Assigned != 2 {
		t.Fatalf("%+v", r)
	}
	if r := se.tick(); r.Assigned != 1 {
		t.Fatalf("%+v", r)
	}
}

// El bucle de producción usa el reloj inyectado (aquí Real, con un tick corto).
func TestSchedulerRunLoopAssigns(t *testing.T) {
	se := newSchedEnv(t, func(c *meta.WorkerSettings) { c.Tick = 5 * time.Millisecond })
	se.sc.Clock = clock.Real{}
	se.reg("n1", 1)
	se.submit("j1")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { se.sc.Run(ctx); close(done) }()
	deadline := time.Now().Add(3 * time.Second)
	for {
		var attempt int
		_ = se.be.Read(ctx, func() { j, _ := se.s.Job("j1"); attempt = j.Attempt })
		if attempt == 1 {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("el bucle Run no asignó el job")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run no terminó al cancelar el contexto")
	}
}

// Aleatorio: workers que se callan, se reinician y terminan jobs; el scheduler tick a
// tick. Invariantes en cada paso; ningún job supera max_attempts; al final todo termina.
func TestSchedulerRandomizedKeepsInvariants(t *testing.T) {
	nSeeds := int64(30)
	if testing.Short() {
		nSeeds = 10
	}
	succeeded, failed, reassigned := 0, 0, 0
	for seed := int64(1); seed <= nSeeds; seed++ {
		r := rand.New(rand.NewSource(seed))
		se := newSchedEnv(t, func(c *meta.WorkerSettings) { c.MaxAttempts = 3 })
		nodes := []string{"n1", "n2", "n3"}
		for _, n := range nodes {
			se.reg(n, 1)
		}
		silent := map[string]bool{}
		jobs := 0
		submit := func() {
			jobs++
			se.submit(fmt.Sprintf("j%d", jobs))
		}
		for i := 0; i < 5; i++ {
			submit()
		}
		finishRandom := func() {
			js := se.s.Jobs()
			j := js[r.Intn(len(js))]
			if j.Status != meta.StatusPending && j.Status != meta.StatusRunning || j.Worker == nil {
				return
			}
			w, _ := se.s.Worker(*j.Worker)
			if w.Status != meta.WorkerAlive || w.Incarnation != j.WorkerIncarnation || silent[w.NodeID] {
				return
			}
			se.finish(j.ID)
		}
		check := func(step int) {
			if err := se.s.CheckInvariants(); err != nil {
				t.Fatalf("[seed %d paso %d] %v", seed, step, err)
			}
			for _, j := range se.s.Jobs() {
				if j.Attempt > 3 {
					t.Fatalf("[seed %d paso %d] job %s con attempt %d > max_attempts", seed, step, j.ID, j.Attempt)
				}
			}
		}
		for step := 0; step < 300; step++ {
			switch r.Intn(10) {
			case 0, 1, 2:
				se.clk.Advance(time.Duration(200+r.Intn(1800)) * time.Millisecond)
				for _, n := range nodes {
					if !silent[n] {
						se.beat(n)
					}
				}
			case 3:
				n := nodes[r.Intn(3)]
				silent[n] = !silent[n]
			case 4:
				n := nodes[r.Intn(3)]
				se.reg(n, 1)
				delete(silent, n)
				se.beat(n)
			case 5, 6:
				rep := se.tick()
				reassigned += rep.Assigned
			case 7, 8:
				finishRandom()
			case 9:
				if jobs < 9 {
					submit()
				}
			}
			check(step)
		}
		for round := 0; round < 200; round++ {
			silent = map[string]bool{}
			se.clk.Advance(time.Second)
			se.beat(nodes...)
			se.tick()
			for _, j := range se.s.Jobs() {
				if (j.Status == meta.StatusPending || j.Status == meta.StatusRunning) && j.Worker != nil {
					if w, _ := se.s.Worker(*j.Worker); w.Status == meta.WorkerAlive && w.Incarnation == j.WorkerIncarnation {
						se.finish(j.ID)
					}
				}
			}
			check(1000 + round)
		}
		perJob := map[string]int{}
		for _, j := range se.s.Jobs() {
			switch j.Status {
			case meta.StatusSucceeded:
				succeeded++
			case meta.StatusFailed:
				failed++
			default:
				t.Fatalf("[seed %d] job %s sin terminar: %+v", seed, j.ID, j)
			}
		}
		for _, m := range se.s.Models("") {
			perJob[m.JobID]++
			if perJob[m.JobID] > 1 {
				t.Fatalf("[seed %d] más de un modelo para %s", seed, m.JobID)
			}
		}
	}
	t.Logf("jobs SUCCEEDED=%d FAILED=%d, asignaciones=%d", succeeded, failed, reassigned)
	if succeeded < 3*int(nSeeds) { // ~5 por semilla en la práctica; 3 es el mínimo para decir que ejercita algo
		t.Fatalf("el escenario no llega a estados útiles: SUCCEEDED=%d", succeeded)
	}
}
