package meta

import (
	"testing"
	"time"
)

// Si todos los workers perdieron su intento, cada uno recibe de nuevo un hueco.
func TestPlanTickReassignsWhenEveryWorkerLostItsAttempt(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	old := now.Add(-8 * time.Second)
	n1, n2 := "n1", "n2"
	cfg := WorkerSettings{Lease: 7 * time.Second, Retire: time.Hour, Batch: 10, MaxAttempts: 3}
	workers := []Worker{
		{NodeID: n1, Incarnation: 1, Status: WorkerAlive, Slots: 1},
		{NodeID: n2, Incarnation: 1, Status: WorkerAlive, Slots: 1},
	}
	jobs := []Job{
		{ID: "a", Status: StatusRunning, Attempt: 1, Worker: &n1, WorkerIncarnation: 1},
		{ID: "b", Status: StatusRunning, Attempt: 1, Worker: &n2, WorkerIncarnation: 1},
	}
	cmds := planTick(now, cfg, workers, jobs,
		map[string]time.Time{n1: now, n2: now},
		map[JobRef]time.Time{{JobID: "a", Attempt: 1}: old, {JobID: "b", Attempt: 1}: old})
	assigned := 0
	for _, c := range cmds {
		if _, ok := c.(Assign); ok {
			assigned++
		}
	}
	if assigned != 2 {
		t.Fatalf("reasignados = %d, se esperaban 2 (%v)", assigned, cmds)
	}
}
