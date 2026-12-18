package meta

import (
	"sync"
	"time"
)

// JobRef identifica un intento concreto de un job: (job_id, attempt).
type JobRef struct {
	JobID   string `json:"job_id"`
	Attempt int    `json:"attempt"`
}

// Liveness guarda, SOLO en la memoria del líder, cuándo se vio por última vez a cada
// worker y cada intento en curso (decisión D-1 de docs/WORKERS.md). No se replica: es
// ruido de alta frecuencia y no sirve a un líder nuevo, que concede una gracia (reset).
//
// Orden de cerrojos: el cerrojo del nodo Raft SIEMPRE antes que l.mu. Los handlers de
// latido llaman a Beat dentro de Read, y el scheduler llama a snapshot dentro de su Read.
type Liveness struct {
	mu         sync.Mutex
	workerSeen map[string]time.Time
	jobSeen    map[JobRef]time.Time
}

func NewLiveness() *Liveness {
	return &Liveness{workerSeen: map[string]time.Time{}, jobSeen: map[JobRef]time.Time{}}
}

// Beat renueva el worker y los intentos que declara estar ejecutando.
func (l *Liveness) Beat(node string, now time.Time, running []JobRef) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.workerSeen[node] = now
	for _, r := range running {
		l.jobSeen[r] = now
	}
}

// Touch marca un intento como visto ahora (al asignarlo o al recibir su started).
func (l *Liveness) Touch(ref JobRef, now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.jobSeen[ref] = now
}

// SeenAt devuelve el último latido recibido de un worker.
func (l *Liveness) SeenAt(node string) (time.Time, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	t, ok := l.workerSeen[node]
	return t, ok
}

// reset concede la GRACIA de un líder nuevo: no sabe cuándo fue el último latido, así
// que todo worker ALIVE y todo intento en curso cuenta como visto ahora. Por eso el
// tiempo de una elección no cuenta para el lease y no hace falta inflarlo (W7).
func (l *Liveness) reset(now time.Time, workers []Worker, jobs []Job) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.workerSeen = map[string]time.Time{}
	l.jobSeen = map[JobRef]time.Time{}
	for _, w := range workers {
		if w.Status == WorkerAlive {
			l.workerSeen[w.NodeID] = now
		}
	}
	for _, j := range jobs {
		if (j.Status == StatusPending || j.Status == StatusRunning) && j.Attempt >= 1 {
			l.jobSeen[JobRef{j.ID, j.Attempt}] = now
		}
	}
}

// snapshot copia los mapas y rellena con `now` lo que falte (un worker recién
// registrado o un intento recién asignado que aún no latió).
func (l *Liveness) snapshot(now time.Time, workers []Worker, jobs []Job) (map[string]time.Time, map[JobRef]time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	w := make(map[string]time.Time, len(workers))
	for _, x := range workers {
		if x.Status != WorkerAlive {
			continue
		}
		t, ok := l.workerSeen[x.NodeID]
		if !ok {
			t = now
			l.workerSeen[x.NodeID] = t
		}
		w[x.NodeID] = t
	}
	j := make(map[JobRef]time.Time, len(jobs))
	for _, x := range jobs {
		if (x.Status != StatusPending && x.Status != StatusRunning) || x.Attempt < 1 {
			continue
		}
		ref := JobRef{x.ID, x.Attempt}
		t, ok := l.jobSeen[ref]
		if !ok {
			t = now
			l.jobSeen[ref] = t
		}
		j[ref] = t
	}
	return w, j
}

// forget limpia las entradas de intentos que ya no existen (terminados o superados).
func (l *Liveness) prune(jobs []Job) {
	l.mu.Lock()
	defer l.mu.Unlock()
	live := map[JobRef]bool{}
	for _, x := range jobs {
		if (x.Status == StatusPending || x.Status == StatusRunning) && x.Attempt >= 1 {
			live[JobRef{x.ID, x.Attempt}] = true
		}
	}
	for r := range l.jobSeen {
		if !live[r] {
			delete(l.jobSeen, r)
		}
	}
}
