// Package worker es la lógica del agente `worker` (docs/WORKERS.md §8): registro, latidos,
// claim, ejecución de un runner con kill si se pierde el lease, y los eventos
// started/commit/fail. No usa time ni la red directamente: reloj e interfaces inyectados.
//
// Modelo de hilos: UN llamador conduce Tick (el bucle de cmd/worker, o el test); cada
// assignment corre en su propia goroutine, cancelable. Toda la política de tiempo vive en
// Tick y usa solo clock.Clock.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"sync"
	"time"

	"github.com/John31415/storm/internal/clock"
)

// Ref identifica un intento: el token de fencing es (job_id, attempt).
type Ref struct {
	JobID   string `json:"job_id"`
	Attempt int    `json:"attempt"`
}

type DatasetRef struct {
	ID       string `json:"id"`
	BlobKey  string `json:"blob_key"`
	Checksum string `json:"checksum"`
	Format   string `json:"format"`
	Path     string `json:"path"` // ruta lógica; el contenido se lee de `store` por BlobKey
	// Replicas: store registrados para el blob (STORE.md §9); se prueban antes que el resto.
	Replicas []string `json:"replicas,omitempty"`
}

type Assignment struct {
	Ref
	Dataset        DatasetRef     `json:"dataset"`
	Algorithm      string         `json:"algorithm"`
	Params         map[string]any `json:"params"`
	LeaseExpiresAt time.Time      `json:"lease_expires_at"`
}

type Artifact struct {
	Key      string   `json:"key"`
	Checksum string   `json:"checksum"`
	Size     int64    `json:"size"`
	Replicas []string `json:"replicas"`
}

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

type RegisterReq struct {
	NodeID, Addr, Nonce string
	CPUs, Slots         int
}

type RegisterResp struct {
	Incarnation uint64
	HeartbeatMS int
	LeaseMS     int
}

// Error es la respuesta de error de meta ya clasificada (Status HTTP + código estable).
type Error struct {
	Status int
	Code   string
}

func (e *Error) Error() string { return fmt.Sprintf("meta %d %s", e.Status, e.Code) }

// Meta es el cliente de PROTOCOLO §5. Un error que no sea *Error (timeout, conexión) es
// «resultado desconocido». Las implementaciones aplican su propio timeout de RPC.
type Meta interface {
	Register(ctx context.Context, r RegisterReq) (RegisterResp, error)
	Heartbeat(ctx context.Context, node string, inc uint64, running []Ref) (revoke []Ref, err error)
	Claim(ctx context.Context, node string, inc uint64, free int, running []Ref) ([]Assignment, error)
	Started(ctx context.Context, ref Ref, node string, inc uint64, at time.Time) error
	Commit(ctx context.Context, ref Ref, node string, inc uint64, at time.Time, a Artifact, metrics map[string]any) error
	Fail(ctx context.Context, ref Ref, node string, inc uint64, at time.Time, code, msg string) error
}

// Runner ejecuta el entrenamiento. Si ctx se cancela DEBE matar el proceso (SIGKILL al grupo).
type Runner interface {
	Run(ctx context.Context, in RunnerInput) (RunnerOutput, error)
}

// ArtifactSink sube el modelo. Provisional hasta `store`: ver WORKERS.md §8.
type ArtifactSink interface {
	Put(ctx context.Context, key, localPath string) (Artifact, error)
}

type DatasetSource interface {
	Materialize(ctx context.Context, d DatasetRef) (relPath string, err error)
}

type Config struct {
	NodeID, Addr string
	CPUs, Slots  int
	Heartbeat    time.Duration // intervalo de latido (el register puede imponer otro)
	ClaimPoll    time.Duration // solo con slot libre
	SelfLease    time.Duration // autoexpiración local (< lease_ms del líder)
	WorkDir      string        // salida del runner: WorkDir/<job>/<attempt>/
}

type Deps struct {
	Meta     Meta
	Runner   Runner
	Sink     ArtifactSink
	Datasets DatasetSource
	Clock    clock.Clock
	Log      *slog.Logger
}

type run struct {
	ref    Ref
	inc    uint64 // incarnation con la que se reclamó: un zombi nunca usa la nueva
	cancel context.CancelFunc
}

type Agent struct {
	dropped map[Ref]bool // intentos cuyo runner murió por una señal ajena (bajo mu)

	cfg Config
	d   Deps

	mu         sync.Mutex
	registered bool
	inc        uint64
	nonce      string
	nonceN     int
	lastAck    time.Time // instante de ENVÍO del último latido con ack (o del register)
	lastHB     time.Time
	lastClaim  time.Time
	runs       map[Ref]*run

	watch    clock.Timer // vigilante de la lease propia (H6-3)
	watchGen uint64      // invalida el callback de un temporizador ya sustituido
}

func New(cfg Config, d Deps) *Agent {
	if d.Log == nil {
		d.Log = slog.New(slog.NewTextHandler(discard{}, nil))
	}
	if cfg.Slots < 1 {
		cfg.Slots = 1
	}
	return &Agent{cfg: cfg, d: d, runs: map[Ref]*run{}}
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }

func isIdentError(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Status == 409 && (e.Code == "stale_incarnation" || e.Code == "worker_not_alive")
}

// definitive: un 4xx de meta no cambia si se repite; 5xx y errores de red sí pueden.
func definitive(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Status >= 400 && e.Status < 500
}

func (a *Agent) refs() []Ref {
	out := make([]Ref, 0, len(a.runs))
	for r := range a.runs {
		out = append(out, r)
	}
	return out
}

// Running devuelve los intentos en curso (diagnóstico y tests).
func (a *Agent) Running() []Ref {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.refs()
}

// Incarnation devuelve la incarnation actual (0 si no está registrado).
func (a *Agent) Incarnation() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.registered {
		return 0
	}
	return a.inc
}

func (a *Agent) killAllLocked(reason string) {
	for r, ru := range a.runs {
		a.d.Log.Warn("runner_killed", "event", "runner_killed", "job_id", r.JobID, "attempt", r.Attempt, "reason", reason)
		ru.cancel()
		delete(a.runs, r)
	}
}

// armLeaseLocked (re)programa la autoexpiración para lastAck+SelfLease. Tick también la
// comprueba, pero Tick puede estar bloqueado en un RPC (hasta un timeout por endpoint de
// meta): sin este temporizador el runner sobreviviría al lease del líder.
func (a *Agent) armLeaseLocked() {
	a.disarmLeaseLocked()
	d := a.lastAck.Add(a.cfg.SelfLease).Sub(a.d.Clock.Now())
	if d <= 0 {
		a.expireLeaseLocked()
		return
	}
	gen := a.watchGen
	a.watch = a.d.Clock.AfterFunc(d, func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		if gen == a.watchGen {
			a.expireLeaseLocked()
		}
	})
}

func (a *Agent) disarmLeaseLocked() {
	a.watchGen++
	if a.watch != nil {
		a.watch.Stop()
		a.watch = nil
	}
}

func (a *Agent) expireLeaseLocked() {
	if !a.registered {
		return
	}
	a.killAllLocked("self_lease_expired")
	a.registered = false
	a.d.Log.Warn("self_lease_expired", "event", "self_lease_expired", "node_id", a.cfg.NodeID)
}

// unregister: la identidad dejó de valer (409) o se perdió el lease propio.
func (a *Agent) unregister(inc uint64, reason string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.registered && a.inc == inc {
		a.disarmLeaseLocked()
		a.killAllLocked(reason)
		a.registered = false
	}
}

// Tick hace lo que toca ahora según el reloj. Es seguro llamarlo con cualquier frecuencia.
func (a *Agent) Tick(ctx context.Context) {
	now := a.d.Clock.Now()

	a.mu.Lock()
	if !a.registered {
		a.mu.Unlock()
		a.register(ctx, now)
		return
	}
	// W10: sin ack durante worker_self_ms ⇒ el líder pronto expirará a este worker y
	// reasignará: dejamos de ejecutar ANTES. Medido desde el ENVÍO del último latido.
	if now.Sub(a.lastAck) >= a.cfg.SelfLease {
		a.disarmLeaseLocked()
		a.expireLeaseLocked()
		a.mu.Unlock()
		return
	}
	inc := a.inc
	doHB := now.Sub(a.lastHB) >= a.cfg.Heartbeat
	free := a.cfg.Slots - len(a.runs)
	doClaim := free > 0 && now.Sub(a.lastClaim) >= a.cfg.ClaimPoll
	running := a.refs()
	if doHB {
		a.lastHB = now
	}
	if doClaim {
		a.lastClaim = now
	}
	a.mu.Unlock()

	if doHB {
		revoke, err := a.d.Meta.Heartbeat(ctx, a.cfg.NodeID, inc, running)
		switch {
		case err == nil:
			a.mu.Lock()
			if a.registered && a.inc == inc {
				a.lastAck = now
				a.armLeaseLocked()
				for _, r := range revoke {
					if ru, ok := a.runs[r]; ok {
						a.d.Log.Warn("runner_killed", "event", "runner_killed", "job_id", r.JobID, "attempt", r.Attempt, "reason", "revoked")
						ru.cancel()
						delete(a.runs, r)
					}
				}
			}
			a.mu.Unlock()
		case isIdentError(err):
			a.unregister(inc, "identity_rejected")
			return
		default: // resultado desconocido: no renueva; la autoexpiración decide
			a.d.Log.Warn("heartbeat_failed", "event", "heartbeat_failed", "error", err.Error())
		}
	}
	if doClaim {
		as, err := a.d.Meta.Claim(ctx, a.cfg.NodeID, inc, free, running)
		if isIdentError(err) {
			a.unregister(inc, "identity_rejected")
			return
		}
		if err != nil {
			return
		}
		for _, as := range as {
			a.start(ctx, inc, as)
		}
	}
}

func (a *Agent) register(ctx context.Context, now time.Time) {
	if a.nonce == "" { // mismo nonce hasta tener éxito: register idempotente
		a.nonceN++
		a.nonce = fmt.Sprintf("%s-%d-%d", a.cfg.NodeID, now.UnixNano(), a.nonceN)
	}
	resp, err := a.d.Meta.Register(ctx, RegisterReq{NodeID: a.cfg.NodeID, Addr: a.cfg.Addr, CPUs: a.cfg.CPUs, Slots: a.cfg.Slots, Nonce: a.nonce})
	if err != nil {
		a.d.Log.Warn("register_failed", "event", "register_failed", "error", err.Error())
		return
	}
	a.mu.Lock()
	a.registered, a.inc, a.nonce = true, resp.Incarnation, ""
	a.lastAck, a.lastHB, a.lastClaim = now, now, time.Time{}
	if resp.HeartbeatMS > 0 {
		a.cfg.Heartbeat = time.Duration(resp.HeartbeatMS) * time.Millisecond
	}
	a.armLeaseLocked()
	a.mu.Unlock()
	a.d.Log.Info("registered", "event", "registered", "node_id", a.cfg.NodeID, "incarnation", resp.Incarnation)
}

func (a *Agent) start(parent context.Context, inc uint64, as Assignment) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.registered || a.inc != inc || len(a.runs) >= a.cfg.Slots {
		return
	}
	if a.dropped[as.Ref] {
		return // claim lo reentrega hasta que meta lo reasigne
	}
	if _, dup := a.runs[as.Ref]; dup {
		return
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(parent)) // la vida del runner no es la de la petición
	r := &run{ref: as.Ref, inc: inc, cancel: cancel}
	a.runs[as.Ref] = r
	go a.execute(ctx, r, as)
}

func (a *Agent) finish(r *run) {
	a.mu.Lock()
	if cur, ok := a.runs[r.ref]; ok && cur == r {
		delete(a.runs, r.ref)
	}
	a.mu.Unlock()
	r.cancel()
}

func (a *Agent) execute(ctx context.Context, r *run, as Assignment) {
	defer a.finish(r)
	ref, node, inc, clk := r.ref, a.cfg.NodeID, r.inc, a.d.Clock
	log := a.d.Log.With("job_id", ref.JobID, "attempt", ref.Attempt)

	// started primero: si el attempt ya no es el actual, no se ejecuta nada (W2).
	if err := a.d.Meta.Started(ctx, ref, node, inc, clk.Now()); err != nil {
		if isIdentError(err) {
			a.unregister(inc, "identity_rejected")
		}
		log.Warn("started_rejected", "event", "started_rejected", "error", err.Error())
		return // si sigue asignado a nosotros, el próximo claim lo reentrega
	}
	rel, err := a.d.Datasets.Materialize(ctx, as.Dataset)
	if err != nil {
		log.Warn("job_fail", "event", "job_fail", "error_code", "dataset_unavailable", "error", err.Error())
		a.report(ctx, r, func() error {
			return a.d.Meta.Fail(ctx, ref, node, inc, clk.Now(), "dataset_unavailable", err.Error())
		})
		return
	}
	outDir := filepath.Join(a.cfg.WorkDir, ref.JobID, fmt.Sprint(ref.Attempt))
	out, err := a.d.Runner.Run(ctx, RunnerInput{JobID: ref.JobID, Attempt: ref.Attempt, Algorithm: as.Algorithm,
		Params: as.Params, DatasetPath: rel, OutputDir: outDir})
	if ctx.Err() != nil {
		return // lease perdido o revoke: nada que reportar (W10)
	}
	if errors.Is(err, ErrRunnerKilled) {
		a.dropAttempt(r, err) // sin fail: el lease del intento vence y meta reasigna
		return
	}
	if err != nil {
		log.Warn("job_fail", "event", "job_fail", "error_code", "runner_crashed", "error", err.Error())
		a.report(ctx, r, func() error {
			return a.d.Meta.Fail(ctx, ref, node, inc, clk.Now(), "runner_crashed", err.Error())
		})
		return
	}
	if !out.OK {
		code := out.ErrorCode
		if code == "" {
			code = "training_error"
		}
		log.Warn("job_fail", "event", "job_fail", "error_code", code, "error", out.Error)
		a.report(ctx, r, func() error { return a.d.Meta.Fail(ctx, ref, node, inc, clk.Now(), code, out.Error) })
		return
	}
	key := fmt.Sprintf("models/%s/%d/%s", ref.JobID, ref.Attempt, out.ArtifactFile)
	art, err := a.d.Sink.Put(ctx, key, filepath.Join(outDir, out.ArtifactFile))
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		log.Warn("job_fail", "event", "job_fail", "error_code", "artifact_upload_failed", "error", err.Error())
		a.report(ctx, r, func() error {
			return a.d.Meta.Fail(ctx, ref, node, inc, clk.Now(), "artifact_upload_failed", err.Error())
		})
		return
	}
	finished := clk.Now()
	a.report(ctx, r, func() error { return a.d.Meta.Commit(ctx, ref, node, inc, finished, art, out.Metrics) })
}

// report envía un evento terminal. Resultado desconocido ⇒ se reintenta el MISMO evento
// (commit y fail son idempotentes en meta). Un 4xx es definitivo: se descarta, sin reintento.
// Antes de cada envío se comprueba que el runner no fue matado.
func (a *Agent) report(ctx context.Context, r *run, send func() error) {
	for {
		if ctx.Err() != nil {
			return
		}
		err := send()
		if err == nil {
			return
		}
		if isIdentError(err) {
			a.unregister(r.inc, "identity_rejected")
			return
		}
		if definitive(err) {
			a.d.Log.Warn("report_dropped", "event", "report_dropped", "job_id", r.ref.JobID, "attempt", r.ref.Attempt, "error", err.Error())
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-a.d.Clock.After(a.cfg.Heartbeat):
		}
	}
}

func asErr(err error, target **Error) bool { return errors.As(err, target) }

// Shutdown mata todos los runners (apagado ordenado del proceso). No reporta nada: los
// jobs en curso se reasignan cuando expire el lease (W10).
func (a *Agent) Shutdown() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.disarmLeaseLocked()
	a.killAllLocked("shutdown")
	a.registered = false
}

// Loop conduce Tick con el reloj inyectado hasta que ctx se cancela; al salir hace Shutdown.
func (a *Agent) Loop(ctx context.Context, every time.Duration) {
	defer a.Shutdown()
	for {
		a.Tick(ctx)
		select {
		case <-ctx.Done():
			return
		case <-a.d.Clock.After(every):
		}
	}
}

// ErrRunnerKilled: el runner murió por una señal que no envió el agente (kill externo, OOM).
// No es un fallo del entrenamiento, así que no se informa: el intento se abandona.
var ErrRunnerKilled = errors.New("el runner murió por una señal")

func (a *Agent) dropAttempt(r *run, cause error) {
	a.mu.Lock()
	if a.dropped == nil {
		a.dropped = map[Ref]bool{}
	}
	a.dropped[r.ref] = true
	a.mu.Unlock()
	a.d.Log.Warn("attempt_dropped", "event", "attempt_dropped", "job_id", r.ref.JobID, "attempt", r.ref.Attempt, "error", cause.Error())
}
