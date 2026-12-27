package meta

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/John31415/storm/internal/clock"
)

// Backend es lo único que el scheduler necesita de Raft. Replica ya lo cumple. La
// lectura es linealizable (ReadIndex): si este nodo no es líder, o no confirmó aún una
// entrada de su mandato, Read falla y el tick no hace nada.
type Backend interface {
	Propose(ctx context.Context, data []byte) (any, error)
	Read(ctx context.Context, fn func()) error
}

// Scheduler corre SOLO en el líder (docs/WORKERS.md §5). Cada tick lee una instantánea del
// estado, decide qué comandos hacen falta y los propone. Todos son CAS (incarnation,
// from_attempt): un tick duplicado, un líder viejo o un reintento son inocuos, y una
// sospecha falsa cuesta trabajo repetido, nunca corrupción (§7).
type Scheduler struct {
	Rep   Backend
	State *State // el MISMO estado que Raft aplica; solo se lee dentro de Rep.Read
	Clock clock.Clock
	Live  *Liveness
	Cfg   WorkerSettings
	Term  func() uint64 // mandato actual de Raft; un cambio = líder nuevo = gracia
	Log   *slog.Logger

	lastTerm uint64 // solo lo toca Tick
}

// TickReport resume lo que hizo un tick (tests, métricas y logs).
type TickReport struct {
	Expired, Retired, Assigned, Abandoned int
	Graced                                bool // este tick concedió la gracia de líder nuevo
	Err                                   error
}

func (sc *Scheduler) log() *slog.Logger {
	if sc.Log == nil {
		return slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return sc.Log
}

// Run ejecuta ticks hasta que ctx se cancele. Usa el reloj inyectado, no time.
func (sc *Scheduler) Run(ctx context.Context) {
	for {
		sc.Tick(ctx)
		select {
		case <-ctx.Done():
			return
		case <-sc.Clock.After(sc.Cfg.Tick):
		}
	}
}

// Tick hace una pasada. Orden de las propuestas: expirar workers, asignar/abandonar jobs
// y, al final, retirar muertos (así el criterio de abandono ve al worker aún presente).
func (sc *Scheduler) Tick(ctx context.Context) TickReport {
	var rep TickReport
	var workers []Worker
	var jobs []Job
	if err := sc.Rep.Read(ctx, func() { workers, jobs = sc.State.Workers(), sc.State.Jobs() }); err != nil {
		rep.Err = err // no es líder, sin mayoría o aún sin no-op confirmado
		return rep
	}
	now := sc.Clock.Now().UTC()
	if term := sc.Term(); term != sc.lastTerm {
		// Líder nuevo: no sabe cuándo fue el último latido. Todo worker ALIVE cuenta como
		// visto ahora, así que el tiempo de la elección NO cuenta para el lease (W7).
		sc.Live.reset(now, workers, jobs)
		sc.lastTerm = term
		rep.Graced = true
		sc.log().Info("scheduler_grace", "event", "scheduler_grace", "term", term)
	}
	seenW, seenJ := sc.Live.snapshot(now, workers, jobs)
	sc.Live.prune(jobs)

	for _, c := range planTick(now, sc.Cfg, workers, jobs, seenW, seenJ) {
		data, err := Encode(c)
		if err != nil {
			rep.Err = err
			return rep
		}
		v, err := sc.Rep.Propose(ctx, data)
		if err != nil {
			rep.Err = err // pérdida de liderazgo o timeout: el siguiente tick lo reintenta
			return rep
		}
		res, _ := v.(Result)
		if res.Err != nil || res.Existing {
			if res.Err != nil {
				sc.log().Debug("scheduler_command_rejected", "command", fmt.Sprintf("%T", c), "error_code", res.Err.Code)
			}
			continue
		}
		switch c := c.(type) {
		case ExpireWorker:
			rep.Expired++
			sc.log().Info("worker_expired", "event", "worker_expired", "node_id", c.NodeID, "incarnation", c.Incarnation)
		case RetireWorker:
			rep.Retired++
			sc.log().Info("worker_retired", "event", "worker_retired", "node_id", c.NodeID)
		case Assign:
			rep.Assigned++
			sc.Live.Touch(JobRef{JobID: c.JobID, Attempt: res.Job.Attempt}, now)
			sc.log().Info("job_assigned", "event", "job_assigned", "job_id", c.JobID,
				"attempt", res.Job.Attempt, "node_id", c.Worker, "incarnation", c.WorkerIncarnation)
		case Abandon:
			rep.Abandoned++
			sc.log().Info("job_abandoned", "event", "job_abandoned", "job_id", c.JobID,
				"attempt", c.Attempt, "error_code", c.ErrorCode)
		}
	}
	return rep
}

func active(j Job) bool { return j.Status == StatusPending || j.Status == StatusRunning }

// planTick decide los comandos de un tick. Es una función pura de (instantánea, tiempo):
// no toca el estado ni el reloj, así que su resultado es reproducible.
func planTick(now time.Time, cfg WorkerSettings, workers []Worker, jobs []Job,
	seenW map[string]time.Time, seenJ map[JobRef]time.Time) []any {

	var expire, assign, retire []any
	alive := map[string]Worker{}
	var aliveNodes []string // ordenados por node_id (Workers() ya lo está)
	for _, w := range workers {
		switch w.Status {
		case WorkerAlive:
			if now.Sub(seenW[w.NodeID]) > cfg.Lease {
				expire = append(expire, ExpireWorker{NodeID: w.NodeID, Incarnation: w.Incarnation, At: now})
				continue // ya no cuenta como candidato en este tick
			}
			alive[w.NodeID] = w
			aliveNodes = append(aliveNodes, w.NodeID)
		case WorkerDead:
			if w.DeadAt != nil && now.Sub(*w.DeadAt) > cfg.Retire {
				retire = append(retire, RetireWorker{NodeID: w.NodeID, Incarnation: w.Incarnation})
			}
		}
	}

	valid := func(j Job) bool {
		if j.Attempt < 1 || j.Worker == nil {
			return false
		}
		w, ok := alive[*j.Worker]
		return ok && w.Incarnation == j.WorkerIncarnation
	}
	load := map[string]int{}
	for _, j := range jobs {
		if active(j) && valid(j) {
			load[*j.Worker]++ // incluye asignados que aún no arrancaron
		}
	}
	pick := func(avoid string) string {
		best := ""
		for _, n := range aliveNodes {
			if n == avoid || load[n] >= alive[n].Slots {
				continue
			}
			if best == "" || load[n] < load[best] { // empate: gana el node_id menor
				best = n
			}
		}
		return best
	}

	n := 0
	for _, j := range jobs { // orden de creación: FIFO
		if n >= cfg.Batch {
			break
		}
		if !active(j) {
			continue
		}
		needs, avoid, ok := false, "", valid(j)
		switch {
		case !ok:
			needs = true
		case now.Sub(seenJ[JobRef{JobID: j.ID, Attempt: j.Attempt}]) > cfg.Lease:
			// El worker late pero no lista este intento: pierde el job. Se evita volver a
			// dárselo salvo que sea el único. Al reasignarlo, su hueco queda libre.
			needs, avoid = true, *j.Worker
		}
		if !needs {
			continue
		}
		if j.Attempt >= cfg.MaxAttempts {
			code, why := "max_attempts_exceeded", "el worker seguía vivo pero perdió el lease del job"
			if !ok {
				code, why = "worker_lost", "el worker del último intento murió o se reinició"
			}
			assign = append(assign, Abandon{JobID: j.ID, Attempt: j.Attempt, ErrorCode: code,
				Error: fmt.Sprintf("%s tras %d intentos", why, j.Attempt), At: now})
			n++
			continue
		}
		if avoid != "" {
			load[avoid]-- // el intento perdido libera su hueco
		}
		best := pick(avoid)
		if best == "" && avoid != "" {
			best = pick("")
		}
		if best == "" {
			continue // sin capacidad: el job espera en la cola
		}
		assign = append(assign, Assign{JobID: j.ID, Worker: best, WorkerIncarnation: alive[best].Incarnation,
			FromAttempt: j.Attempt, At: now})
		load[best]++
		n++
	}
	return append(append(expire, assign...), retire...)
}
