package meta

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// WorkerSettings son los parámetros de membresía y scheduling del líder
// (docs/WORKERS.md §6). Todas las réplicas deben arrancar con los MISMOS valores: quien
// lidera impone Lease y MaxQueue y entrega Heartbeat y Lease a los agentes en register.
type WorkerSettings struct {
	Heartbeat   time.Duration // intervalo de latido que se pide a los agentes
	Lease       time.Duration // sin latidos durante este tiempo ⇒ sospecha (ExpireWorker)
	Tick        time.Duration // periodo del scheduler
	Retire      time.Duration // tiempo que un worker DEAD permanece visible
	MaxAttempts int           // asignaciones máximas por job (solo por pérdida de infraestructura)
	MaxQueue    int           // tope de la cola de espera al admitir un job
	Batch       int           // propuestas máximas por tick
	// MinReplicas: réplicas distintas que exige un commit (y un dataset con blob). 0 = sin
	// chequeo (tests y herramientas; DefaultWorkerSettings). LoadWorkerSettings lo fija a 3.
	MinReplicas int
}

// DefaultWorkerSettings devuelve los valores provisionales (⟂) de WORKERS.md §6.
func DefaultWorkerSettings() WorkerSettings {
	return WorkerSettings{
		Heartbeat: time.Second, Lease: 7 * time.Second, Tick: 200 * time.Millisecond,
		Retire: 300 * time.Second, MaxAttempts: 3, MaxQueue: 16, Batch: 8,
	}
}

// LoadWorkerSettings lee STORM_WORKER_HEARTBEAT_MS y STORM_META_{LEASE,SCHED_TICK,RETIRE}_MS,
// STORM_META_MAX_ATTEMPTS, STORM_META_MAX_QUEUE y STORM_META_SCHED_BATCH. Devuelve TODOS
// los errores a la vez.
func LoadWorkerSettings(getenv func(string) string) (WorkerSettings, error) {
	s := DefaultWorkerSettings()
	s.MinReplicas = 3 // docs/STORE.md D1/D2: RF=3 exacto
	var errs []error
	pos := func(key string) (int, bool) {
		raw := strings.TrimSpace(getenv(key))
		if raw == "" {
			return 0, false
		}
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			errs = append(errs, fmt.Errorf("%s inválido: %q (se espera un entero > 0)", key, raw))
			return 0, false
		}
		return n, true
	}
	for _, f := range []struct {
		key string
		dst *time.Duration
	}{
		{"STORM_WORKER_HEARTBEAT_MS", &s.Heartbeat},
		{"STORM_META_LEASE_MS", &s.Lease},
		{"STORM_META_SCHED_TICK_MS", &s.Tick},
		{"STORM_META_RETIRE_MS", &s.Retire},
	} {
		if n, ok := pos(f.key); ok {
			*f.dst = time.Duration(n) * time.Millisecond
		}
	}
	for _, f := range []struct {
		key string
		dst *int
	}{
		{"STORM_META_MAX_ATTEMPTS", &s.MaxAttempts},
		{"STORM_META_MAX_QUEUE", &s.MaxQueue},
		{"STORM_META_SCHED_BATCH", &s.Batch},
		{"STORM_META_MIN_REPLICAS", &s.MinReplicas},
	} {
		if n, ok := pos(f.key); ok {
			*f.dst = n
		}
	}
	if s.Lease < 3*s.Heartbeat {
		errs = append(errs, errors.New("LEASE_MS debe ser al menos 3 × HEARTBEAT_MS: con menos, un latido perdido ya es sospecha"))
	}
	if s.Tick > s.Heartbeat {
		errs = append(errs, errors.New("SCHED_TICK_MS no puede superar HEARTBEAT_MS"))
	}
	if len(errs) > 0 {
		return WorkerSettings{}, errors.Join(errs...)
	}
	return s, nil
}
