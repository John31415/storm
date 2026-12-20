package meta_test

import (
	"context"
	"testing"
	"time"

	"github.com/John31415/storm/internal/meta"
)

func TestPlanRepairOrdersByRisk(t *testing.T) {
	a := meta.BlobRef{Kind: "model", ID: "a", Key: "models/a/1/m", Checksum: ck, Replicas: []string{"n1", "n2", "n3"}}
	b := meta.BlobRef{Kind: "model", ID: "b", Key: "models/b/1/m", Checksum: ck, Replicas: []string{"n1", "n2", "n3"}}
	obs := map[string]meta.StoreObs{
		"n1": upWith(a.Key, b.Key), "n2": upWith(a.Key), // a tiene 2 confirmadas (n1,n2); b solo 1 (n1)
		"n3": upWith(), "n4": upWith(), "n5": upWith(),
	}
	p := meta.PlanRepair([]meta.BlobRef{a, b}, obs, 3, 5*time.Second) // a va primero en el registro
	if len(p.Actions) != 2 || p.Actions[0].Ref.ID != "b" || p.Actions[1].Ref.ID != "a" {
		t.Fatalf("debe reparar primero b (1 confirmada) y luego a (2): %+v", p.Actions)
	}
}

func TestNextWait(t *testing.T) {
	cfg := meta.DefaultRepairSettings(3)
	cases := []struct {
		name string
		rep  meta.RepairReport
		want time.Duration
	}{
		{"avanzó y queda trabajo", meta.RepairReport{Repaired: 2, Pending: 3}, cfg.Busy},
		{"avanzó y no queda trabajo", meta.RepairReport{Repaired: 2}, cfg.Tick},
		{"queda trabajo pero no avanza (sin bucle caliente)", meta.RepairReport{Pending: 3, PullsFailed: 2}, cfg.Tick},
		{"error (no es líder)", meta.RepairReport{Repaired: 1, Pending: 1, Err: context.Canceled}, cfg.Tick},
		{"ocioso", meta.RepairReport{}, cfg.Tick},
	}
	for _, c := range cases {
		if got := meta.NextWait(c.rep, cfg); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
	cfg.Busy = 0
	if got := meta.NextWait(meta.RepairReport{Repaired: 1, Pending: 1}, cfg); got != cfg.Tick {
		t.Errorf("Busy=0 desactiva el modo rápido, got %v", got)
	}
}

// El backlog medido en R1/R2: con 5 blobs en riesgo y Parallel=2 el reparador drena 2+2+1 y reporta Pending.
func TestRepairerDrainsBacklogReportingPending(t *testing.T) {
	r, _ := newRig(t)
	ctx := context.Background()
	for i := 0; i < 4; i++ {
		id := "d-y" + string(rune('a'+i))
		k := "datasets/" + id + "/data"
		r.e.ok(meta.CreateDataset{ID: id, Name: id, Path: "p", Format: "csv", Checksum: ck, BlobKey: k, Replicas: []string{"n1", "n2", "n3"}, MinReplicas: 3, At: T0})
		for _, n := range []string{"n1", "n2", "n3"} {
			r.fs.put(n, k, ck, 500_000)
		}
	}
	r.rp.Tick(ctx)
	r.fs.setUp("n3", false)
	r.rp.Tick(ctx)
	r.clk.Advance(6 * time.Second)
	want := [][2]int{{2, 3}, {2, 1}, {1, 0}} // {reparados, pendientes} por tick
	for i, w := range want {
		rep := r.rp.Tick(ctx)
		if rep.Repaired != w[0] || rep.Pending != w[1] {
			t.Fatalf("tick %d: repaired=%d pending=%d, quería %v (%+v)", i, rep.Repaired, rep.Pending, w, rep)
		}
	}
	if rep := r.rp.Tick(ctx); rep.UnderReplicated != 0 || rep.Pending != 0 {
		t.Fatalf("debe quedar drenado: %+v", rep)
	}
}

func TestRepairBusySetting(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	s, err := meta.LoadRepairSettings(env(map[string]string{"STORM_META_REPAIR_BUSY_MS": "50"}), 3)
	if err != nil || s.Busy != 50*time.Millisecond {
		t.Fatalf("%+v %v", s, err)
	}
}
