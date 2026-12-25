package worker

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/John31415/storm/internal/clock"
)

var t0 = time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)

// fakeMeta registra las llamadas y permite inyectar respuestas.
type fakeMeta struct {
	mu        sync.Mutex
	inc       uint64
	registers int
	hbErr     error
	hbRevoke  []Ref
	hbFn      func() error // si no es nil, simula un latido que tarda (corre sin el cerrojo)
	assign    []Assignment // se entregan una vez
	startedFn func() error
	commitFn  func() error
	calls     map[string]int
	incSeen   map[string][]uint64 // incarnation usada por cada tipo de llamada
	failCodes []string
	commits   int
}

func newMeta() *fakeMeta { return &fakeMeta{calls: map[string]int{}, incSeen: map[string][]uint64{}} }

func (m *fakeMeta) rec(k string, inc uint64) {
	m.calls[k]++
	m.incSeen[k] = append(m.incSeen[k], inc)
}
func (m *fakeMeta) count(k string) int { m.mu.Lock(); defer m.mu.Unlock(); return m.calls[k] }

func (m *fakeMeta) Register(_ context.Context, r RegisterReq) (RegisterResp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.registers++
	m.inc++
	m.rec("register", m.inc)
	return RegisterResp{Incarnation: m.inc, HeartbeatMS: 1000, LeaseMS: 7000}, nil
}
func (m *fakeMeta) Heartbeat(_ context.Context, _ string, inc uint64, _ []Ref) ([]Ref, error) {
	m.mu.Lock()
	m.rec("heartbeat", inc)
	if fn := m.hbFn; fn != nil {
		m.mu.Unlock()
		return nil, fn()
	}
	defer m.mu.Unlock()
	rv := m.hbRevoke
	m.hbRevoke = nil
	return rv, m.hbErr
}
func (m *fakeMeta) Claim(_ context.Context, _ string, inc uint64, _ int, _ []Ref) ([]Assignment, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rec("claim", inc)
	a := m.assign
	m.assign = nil
	return a, nil
}
func (m *fakeMeta) Started(_ context.Context, _ Ref, _ string, inc uint64, _ time.Time) error {
	m.mu.Lock()
	fn := m.startedFn
	m.rec("started", inc)
	m.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return nil
}
func (m *fakeMeta) Commit(_ context.Context, _ Ref, _ string, inc uint64, _ time.Time, _ Artifact, _ map[string]any) error {
	m.mu.Lock()
	fn := m.commitFn
	m.rec("commit", inc)
	m.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return nil
}
func (m *fakeMeta) Fail(_ context.Context, _ Ref, _ string, inc uint64, _ time.Time, code, _ string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rec("fail", inc)
	m.failCodes = append(m.failCodes, code)
	return nil
}

// blockingRunner espera a release (éxito) o a que se cancele su ctx (kill).
type blockingRunner struct {
	started chan struct{}
	release chan RunnerOutput
	killed  chan struct{}
	runs    int
	mu      sync.Mutex
}

func newRunner() *blockingRunner {
	return &blockingRunner{started: make(chan struct{}, 8), release: make(chan RunnerOutput, 1), killed: make(chan struct{}, 8)}
}
func (r *blockingRunner) Run(ctx context.Context, _ RunnerInput) (RunnerOutput, error) {
	r.mu.Lock()
	r.runs++
	r.mu.Unlock()
	r.started <- struct{}{}
	select {
	case out := <-r.release:
		return out, nil
	case <-ctx.Done():
		r.killed <- struct{}{}
		return RunnerOutput{}, ctx.Err()
	}
}

type okSink struct{ err error }

func (s okSink) Put(_ context.Context, key, _ string) (Artifact, error) {
	if s.err != nil {
		return Artifact{}, s.err
	}
	return Artifact{Key: key, Checksum: "sha256:x", Size: 1, Replicas: []string{"n1"}}, nil
}

type okDS struct{}

func (okDS) Materialize(_ context.Context, d DatasetRef) (string, error) { return d.Path, nil }

type rig struct {
	t   *testing.T
	clk *clock.Manual
	m   *fakeMeta
	r   *blockingRunner
	a   *Agent
}

func newRig(t *testing.T, sink ArtifactSink) *rig {
	clk := clock.NewManual(t0)
	m, r := newMeta(), newRunner()
	cfg := Config{NodeID: "n1", Addr: "n1:7003", CPUs: 2, Slots: 1, Heartbeat: time.Second, ClaimPoll: 500 * time.Millisecond,
		SelfLease: 5 * time.Second, WorkDir: "/tmp/w"}
	if sink == nil {
		sink = okSink{}
	}
	a := New(cfg, Deps{Meta: m, Runner: r, Sink: sink, Datasets: okDS{}, Clock: clk})
	return &rig{t: t, clk: clk, m: m, r: r, a: a}
}

func (g *rig) job(id string, attempt int) {
	g.m.mu.Lock()
	g.m.assign = []Assignment{{Ref: Ref{JobID: id, Attempt: attempt}, Dataset: DatasetRef{Path: "mpg.csv"}, Algorithm: "linear_regression"}}
	g.m.mu.Unlock()
}

// step avanza el reloj ms y hace un Tick.
func (g *rig) step(d time.Duration) {
	g.clk.Advance(d)
	g.a.Tick(context.Background())
}

func (g *rig) waitRunning() {
	g.t.Helper()
	select {
	case <-g.r.started:
	case <-time.After(2 * time.Second):
		g.t.Fatal("el runner no arrancó")
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for i := 0; i < 400; i++ {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("no se cumplió: %s", what)
}

func (g *rig) startJob() {
	g.t.Helper()
	g.step(0) // register
	if g.a.Incarnation() != 1 {
		g.t.Fatalf("incarnation %d", g.a.Incarnation())
	}
	g.job("job-1", 1)
	g.step(time.Second) // claim ⇒ start
	g.waitRunning()
}

func TestAgentRunsAndCommits(t *testing.T) {
	g := newRig(t, nil)
	g.startJob()
	g.r.release <- RunnerOutput{OK: true, ArtifactFile: "model.joblib", Metrics: map[string]any{"r2": 0.8}}
	eventually(t, "commit", func() bool { return g.m.count("commit") == 1 })
	eventually(t, "slot libre", func() bool { return len(g.a.Running()) == 0 })
	if g.m.count("started") != 1 || g.m.count("fail") != 0 {
		t.Fatalf("started=%d fail=%d", g.m.count("started"), g.m.count("fail"))
	}
}

// W10: sin latidos con ack durante worker_self_ms el agente mata el runner y NO reporta nada.
func TestAgentKillsRunnerAfterSelfLeaseExpires(t *testing.T) {
	g := newRig(t, nil)
	g.startJob()
	g.m.mu.Lock()
	g.m.hbErr = errors.New("timeout") // meta no responde: resultado desconocido
	g.m.mu.Unlock()
	for i := 0; i < 6; i++ { // 6 s sin ack (> 5 s)
		g.step(time.Second)
	}
	select {
	case <-g.r.killed:
	case <-time.After(2 * time.Second):
		t.Fatal("el runner no fue matado tras perder el lease propio")
	}
	// tras matar, el agente se re-registra solo (H10): incarnation nueva, sin runners.
	if g.a.Incarnation() != 2 || len(g.a.Running()) != 0 {
		t.Fatalf("incarnation=%d running=%v, esperaba re-registro con 2 y sin runners", g.a.Incarnation(), g.a.Running())
	}
	if g.m.count("commit") != 0 || g.m.count("fail") != 0 {
		t.Fatal("un runner matado no debe reportar commit ni fail")
	}
}

// Justo antes del límite NO se mata: la autoexpiración no es más agresiva de lo pedido.
func TestAgentKeepsRunnerBeforeSelfLease(t *testing.T) {
	g := newRig(t, nil)
	g.startJob()
	g.m.mu.Lock()
	g.m.hbErr = errors.New("timeout")
	g.m.mu.Unlock()
	for i := 0; i < 3; i++ { // 3 s sin ack desde el último
		g.step(time.Second)
	}
	select {
	case <-g.r.killed:
		t.Fatal("matado antes de worker_self_ms")
	case <-time.After(50 * time.Millisecond):
	}
}

func TestAgentKillsRunnerOnRevoke(t *testing.T) {
	g := newRig(t, nil)
	g.startJob()
	g.m.mu.Lock()
	g.m.hbRevoke = []Ref{{JobID: "job-1", Attempt: 1}}
	g.m.mu.Unlock()
	g.step(time.Second)
	select {
	case <-g.r.killed:
	case <-time.After(2 * time.Second):
		t.Fatal("el runner no fue matado tras revoke")
	}
	if g.m.count("commit")+g.m.count("fail") != 0 {
		t.Fatal("un job revocado no debe reportar")
	}
}

// Zombi: 409 stale_incarnation en un latido ⇒ matar, re-registrar con otra incarnation,
// y las llamadas posteriores usan la NUEVA.
func TestZombieAgentReRegistersOn409(t *testing.T) {
	g := newRig(t, nil)
	g.startJob()
	g.m.mu.Lock()
	g.m.hbErr = &Error{Status: 409, Code: "stale_incarnation"}
	g.m.mu.Unlock()
	g.step(time.Second)
	select {
	case <-g.r.killed:
	case <-time.After(2 * time.Second):
		t.Fatal("el zombi no mató su runner")
	}
	g.m.mu.Lock()
	g.m.hbErr = nil
	g.m.mu.Unlock()
	g.step(time.Second) // register
	if g.a.Incarnation() != 2 {
		t.Fatalf("incarnation %d, esperaba 2", g.a.Incarnation())
	}
	g.step(time.Second)
	g.m.mu.Lock()
	last := g.m.incSeen["heartbeat"][len(g.m.incSeen["heartbeat"])-1]
	g.m.mu.Unlock()
	if last != 2 {
		t.Fatalf("el latido posterior usó incarnation %d", last)
	}
}

// Un commit rechazado con 409 stale_attempt se descarta: sin reintento y sin fail.
func TestCommitOfStaleAttemptIsDropped(t *testing.T) {
	g := newRig(t, nil)
	g.m.commitFn = func() error { return &Error{Status: 409, Code: "stale_attempt"} }
	g.startJob()
	g.r.release <- RunnerOutput{OK: true, ArtifactFile: "model.joblib"}
	eventually(t, "commit", func() bool { return g.m.count("commit") >= 1 })
	eventually(t, "slot libre", func() bool { return len(g.a.Running()) == 0 })
	g.step(10 * time.Second)
	if g.m.count("commit") != 1 || g.m.count("fail") != 0 {
		t.Fatalf("commit=%d fail=%d", g.m.count("commit"), g.m.count("fail"))
	}
}

// Resultado desconocido (503) ⇒ se reintenta el mismo commit hasta que se confirma.
func TestCommitRetriedOnUnknownResult(t *testing.T) {
	g := newRig(t, nil)
	var n atomic.Int32
	g.m.commitFn = func() error {
		if n.Add(1) < 3 {
			return &Error{Status: 503, Code: "no_quorum"}
		}
		return nil
	}
	g.startJob()
	g.r.release <- RunnerOutput{OK: true, ArtifactFile: "model.joblib"}
	for i := 0; i < 4; i++ {
		eventually(t, "intento", func() bool { return g.m.count("commit") >= i+1 || n.Load() >= 3 })
		g.clk.Advance(time.Second)
	}
	eventually(t, "3 commits", func() bool { return g.m.count("commit") == 3 })
	eventually(t, "slot libre", func() bool { return len(g.a.Running()) == 0 })
}

// started con stale_attempt: no se ejecuta nada.
func TestStaleStartedRunsNothing(t *testing.T) {
	g := newRig(t, nil)
	g.m.startedFn = func() error { return &Error{Status: 409, Code: "stale_attempt"} }
	g.step(0)
	g.job("job-1", 1)
	g.step(time.Second)
	eventually(t, "started", func() bool { return g.m.count("started") == 1 })
	eventually(t, "slot libre", func() bool { return len(g.a.Running()) == 0 })
	g.r.mu.Lock()
	defer g.r.mu.Unlock()
	if g.r.runs != 0 {
		t.Fatal("se ejecutó el runner con un attempt obsoleto")
	}
}

func TestUploadFailureReportsArtifactUploadFailed(t *testing.T) {
	g := newRig(t, okSink{err: errors.New("disco lleno")})
	g.startJob()
	g.r.release <- RunnerOutput{OK: true, ArtifactFile: "model.joblib"}
	eventually(t, "fail", func() bool { return g.m.count("fail") == 1 })
	g.m.mu.Lock()
	defer g.m.mu.Unlock()
	if g.m.failCodes[0] != "artifact_upload_failed" || g.m.commits != 0 || g.m.calls["commit"] != 0 {
		t.Fatalf("codes=%v", g.m.failCodes)
	}
}

func TestRunnerFailureIsReportedWithItsCode(t *testing.T) {
	g := newRig(t, nil)
	g.startJob()
	g.r.release <- RunnerOutput{OK: false, ErrorCode: "dataset_unavailable", Error: "x"}
	eventually(t, "fail", func() bool { return g.m.count("fail") == 1 })
}

// Los slots acotan la concurrencia: con 1 slot ocupado no se reclama otro.
func TestNoClaimWhenNoFreeSlot(t *testing.T) {
	g := newRig(t, nil)
	g.startJob()
	before := g.m.count("claim")
	g.step(time.Second)
	g.step(time.Second)
	if g.m.count("claim") != before {
		t.Fatal("reclamó con el slot ocupado")
	}
}

// H6-3 (docs/PARTICION.md): la autoexpiración debe cumplirse aunque Tick esté BLOQUEADO en un
// RPC (red colgada). killedDuringHeartbeat lanza un latido que tarda `hang` y responde si el
// runner fue matado antes de que ese latido volviera.
func killedDuringHeartbeat(g *rig, hang time.Duration) (killed bool) {
	g.m.mu.Lock()
	g.m.hbFn = func() error {
		g.clk.Advance(hang)
		select {
		case <-g.r.killed:
			killed = true
		case <-time.After(300 * time.Millisecond):
		}
		return errors.New("timeout")
	}
	g.m.mu.Unlock()
	g.step(time.Second) // el latido sale 1 s después del último con ack
	return killed
}

// Último ack en t; el latido sale en t+1 s y cuelga. La lease propia (5 s) vence en t+5 s.
func TestSelfLeaseExpiresWhileHeartbeatHangs(t *testing.T) {
	for _, tc := range []struct {
		name       string
		healthy    int // latidos con ack antes del cuelgue: el vigilante debe renovarse
		hang       time.Duration
		wantKilled bool
	}{
		{"vence colgado", 0, 4100 * time.Millisecond, true},
		{"vence tras latidos sanos", 10, 4100 * time.Millisecond, true},
		{"aun no vence", 0, 3900 * time.Millisecond, false},
		{"aun no vence tras latidos sanos", 10, 3900 * time.Millisecond, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newRig(t, nil)
			g.startJob()
			for i := 0; i < tc.healthy; i++ {
				g.step(time.Second)
			}
			if got := killedDuringHeartbeat(g, tc.hang); got != tc.wantKilled {
				t.Fatalf("matado durante el latido = %v, esperaba %v", got, tc.wantKilled)
			}
		})
	}
}
