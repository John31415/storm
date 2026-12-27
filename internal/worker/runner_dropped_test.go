package worker

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/John31415/storm/internal/clock"
)

type killedRunner struct{ runs atomic.Int32 }

func (r *killedRunner) Run(context.Context, RunnerInput) (RunnerOutput, error) {
	r.runs.Add(1)
	return RunnerOutput{}, fmt.Errorf("%w: signal: killed", ErrRunnerKilled)
}

// Un runner muerto por una señal ajena: sin fail, sin latir por el intento (su lease vence en
// meta) y sin volver a ejecutarlo cuando claim lo reentrega.
func TestAgentDropsAttemptWhenRunnerIsKilled(t *testing.T) {
	clk := clock.NewManual(t0)
	m, r := newMeta(), &killedRunner{}
	a := New(Config{NodeID: "n1", Addr: "n1:7003", CPUs: 2, Slots: 1, Heartbeat: time.Second,
		ClaimPoll: 500 * time.Millisecond, SelfLease: 5 * time.Second, WorkDir: t.TempDir()},
		Deps{Meta: m, Datasets: okDS{}, Runner: r, Sink: okSink{}, Clock: clk,
			Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	ctx := context.Background()
	as := Assignment{Ref: Ref{JobID: "j1", Attempt: 1}}

	a.Tick(ctx) // register
	m.mu.Lock()
	m.assign = []Assignment{as}
	m.mu.Unlock()
	a.Tick(ctx) // claim

	deadline := time.Now().Add(5 * time.Second)
	for len(a.Running()) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("el intento sigue figurando en curso")
		}
		time.Sleep(time.Millisecond)
	}

	m.mu.Lock()
	m.assign = []Assignment{as} // claim lo reentrega mientras meta no reasigna
	m.mu.Unlock()
	clk.Advance(500 * time.Millisecond)
	a.Tick(ctx)

	if n := len(a.Running()); n != 0 {
		t.Fatalf("se volvió a aceptar el intento abandonado (%d en curso)", n)
	}
	if got := r.runs.Load(); got != 1 {
		t.Fatalf("ejecuciones = %d, se esperaba 1", got)
	}
	if got := m.count("claim"); got != 2 {
		t.Fatalf("claims = %d, se esperaba 2", got)
	}
	if got := m.count("fail"); got != 0 {
		t.Fatalf("fail = %d, se esperaba 0", got)
	}
}
