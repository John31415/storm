package meta_test

import (
	"strings"
	"testing"
	"time"

	"github.com/John31415/storm/internal/meta"
)

func env1(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestWorkerSettingsDefaultsMatchWorkersMD(t *testing.T) {
	s, err := meta.LoadWorkerSettings(env1(nil))
	if err != nil {
		t.Fatal(err)
	}
	if s.Heartbeat != time.Second || s.Lease != 7*time.Second || s.Tick != 200*time.Millisecond ||
		s.Retire != 300*time.Second || s.MaxAttempts != 3 || s.MaxQueue != 16 || s.Batch != 8 {
		t.Fatalf("valores por defecto distintos de docs/WORKERS.md §6: %+v", s)
	}
}

func TestWorkerSettingsOverrides(t *testing.T) {
	s, err := meta.LoadWorkerSettings(env1(map[string]string{
		"STORM_WORKER_HEARTBEAT_MS": "500", "STORM_META_LEASE_MS": "3000", "STORM_META_SCHED_TICK_MS": "100",
		"STORM_META_RETIRE_MS": "60000", "STORM_META_MAX_ATTEMPTS": "5", "STORM_META_MAX_QUEUE": "40", "STORM_META_SCHED_BATCH": "2",
	}))
	if err != nil || s.Heartbeat != 500*time.Millisecond || s.Lease != 3*time.Second || s.MaxAttempts != 5 || s.MaxQueue != 40 || s.Batch != 2 {
		t.Fatalf("%+v %v", s, err)
	}
}

func TestWorkerSettingsReportAllErrorsAtOnce(t *testing.T) {
	_, err := meta.LoadWorkerSettings(env1(map[string]string{
		"STORM_META_LEASE_MS": "abc", "STORM_META_MAX_ATTEMPTS": "0", "STORM_WORKER_HEARTBEAT_MS": "-1",
	}))
	if err == nil {
		t.Fatal("se esperaban errores")
	}
	for _, want := range []string{"STORM_META_LEASE_MS", "STORM_META_MAX_ATTEMPTS", "STORM_WORKER_HEARTBEAT_MS"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("falta %s en: %v", want, err)
		}
	}
}

func TestWorkerSettingsRelations(t *testing.T) {
	// El lease debe cubrir varios latidos, y el tick no puede ser más lento que el latido.
	if _, err := meta.LoadWorkerSettings(env1(map[string]string{"STORM_META_LEASE_MS": "2500"})); err == nil {
		t.Fatal("lease < 3 × heartbeat debía rechazarse")
	}
	if _, err := meta.LoadWorkerSettings(env1(map[string]string{"STORM_META_SCHED_TICK_MS": "1500"})); err == nil {
		t.Fatal("tick > heartbeat debía rechazarse")
	}
}
