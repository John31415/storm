package meta_test

import (
	"context"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/John31415/storm/internal/meta"
	"github.com/John31415/storm/internal/raft"
	"github.com/John31415/storm/internal/raft/raftsim"
)

// pumpBackend adapta un nodo del clúster simulado al Backend del scheduler. El clúster
// simulado es de un solo hilo y el tiempo solo avanza con Run, así que cada Propose y cada
// Read «bombean» la simulación hasta que su callback se dispara (como hace client.do).
type pumpBackend struct {
	c  *raftsim.Cluster
	id string
}

func (b pumpBackend) Propose(ctx context.Context, data []byte) (any, error) {
	var done bool
	var val any
	var perr error
	b.c.Nodes[b.id].Propose(data, func(v any, err error) { done, val, perr = true, v, err })
	b.c.RunUntil(3*time.Second, func() bool { return done })
	if !done {
		return nil, raft.ErrTimeout
	}
	return val, perr
}

func (b pumpBackend) Read(ctx context.Context, fn func()) error {
	var done bool
	var perr error
	b.c.Nodes[b.id].Read(fn, func(err error) { done, perr = true, err })
	b.c.RunUntil(3*time.Second, func() bool { return done })
	if !done {
		return raft.ErrTimeout
	}
	return perr
}

// W7 sobre Raft de verdad (simnet con pérdida y duplicados): cuando cae el líder y se
// elige otro, el líder nuevo NO expira a workers sanos por el silencio de la elección, los
// jobs conservan su attempt y, en cambio, un worker que de verdad calla sí se expira y sus
// jobs se reasignan.
func TestSchedulerOnRealRaftSurvivesLeaderFailover(t *testing.T) {
	ctx := context.Background()
	for _, seed := range scaledSeeds(6, 3) {
		c := metaCluster(t, seed)
		c.WaitLeader(15 * time.Second)
		cl := &client{t: t, c: c, rnd: rand.New(rand.NewSource(seed))}
		cl.ok(meta.CreateDataset{ID: "d-1", Name: "auto-mpg", Path: "mpg.csv", Format: "csv", SizeBytes: 8, At: T0}, false)
		workers := []string{"n1", "n2", "n3"}
		for _, w := range workers {
			cl.ok(meta.Register{NodeID: w, Addr: w + ":7003", CPUs: 2, Slots: 2, Nonce: w + "-a", At: T0}, true)
		}
		const nJobs = 4
		for i := 0; i < nJobs; i++ {
			cl.ok(meta.CreateJob{ID: fmt.Sprintf("job-%d", i), DatasetID: "d-1", Algorithm: "linear_regression", At: T0}, true)
		}

		cfg := meta.DefaultWorkerSettings()
		cfg.Lease = 4 * time.Second
		scheds := map[string]*meta.Scheduler{}
		lives := map[string]*meta.Liveness{}
		for _, id := range c.IDs {
			id := id
			lives[id] = meta.NewLiveness()
			scheds[id] = &meta.Scheduler{Rep: pumpBackend{c, id}, State: stateOf(c, id), Clock: c.Clk, Live: lives[id], Cfg: cfg,
				Term: func() uint64 { return uint64(c.Nodes[id].Status().Term) }}
		}
		silent := map[string]bool{}
		var expired, abandoned, graced int
		// round: los agentes latidan al líder actual (si lo hay), el líder hace un tick y pasa 1 s.
		round := func() {
			l := c.Leader()
			if l != "" {
				st := stateOf(c, l)
				for _, w := range workers {
					if silent[w] {
						continue
					}
					var held []meta.JobRef
					for _, j := range st.Jobs() {
						if j.Worker != nil && *j.Worker == w && (j.Status == meta.StatusPending || j.Status == meta.StatusRunning) {
							held = append(held, meta.JobRef{JobID: j.ID, Attempt: j.Attempt})
						}
					}
					lives[l].Beat(w, c.Clk.Now(), held)
				}
				r := scheds[l].Tick(ctx)
				expired += r.Expired
				abandoned += r.Abandoned
				if r.Graced {
					graced++
				}
			}
			c.Run(time.Second)
		}
		attemptsOf := func(id string) int {
			st := stateOf(c, c.Leader())
			j, _ := st.Job(id)
			return j.Attempt
		}

		// A: se asignan los 4 jobs.
		for i := 0; i < 8 && func() bool {
			l := c.Leader()
			if l == "" {
				return true
			}
			for k := 0; k < nJobs; k++ {
				if j, _ := stateOf(c, l).Job(fmt.Sprintf("job-%d", k)); j.Attempt == 0 {
					return true
				}
			}
			return false
		}(); i++ {
			round()
		}
		for k := 0; k < nJobs; k++ {
			if a := attemptsOf(fmt.Sprintf("job-%d", k)); a != 1 {
				t.Fatalf("[seed %d] job-%d attempt %d tras la fase A", seed, k, a)
			}
		}

		// El caos del cliente puede dejar réplicas caídas: la fase B exige 5 vivas y estables
		// (si no, Crash(old) deja sin quórum y el test mide el arnés, no el scheduler).
		c.Net.Heal()
		for _, id := range c.IDs {
			if c.Down[id] {
				c.Restart(id)
			}
		}
		c.WaitLeader(30 * time.Second)

		// B: cae el líder; con el nuevo, 10 s de latidos normales. Nada debe expirar.
		old := c.Leader()
		c.Crash(old)
		if l := c.WaitLeader(15 * time.Second); l == "" || l == old {
			t.Fatalf("[seed %d] sin líder nuevo tras caer %s", seed, old)
		}
		expired, graced = 0, 0
		for i := 0; i < 10; i++ {
			round()
		}
		if expired != 0 || abandoned != 0 || graced < 1 {
			t.Fatalf("[seed %d] W7: tras la elección expiraron %d workers sanos, abandonados=%d, graced=%d", seed, expired, abandoned, graced)
		}
		for k := 0; k < nJobs; k++ {
			if a := attemptsOf(fmt.Sprintf("job-%d", k)); a != 1 {
				t.Fatalf("[seed %d] job-%d perdió su attempt tras la elección: %d", seed, k, a)
			}
		}

		// C: n3 calla de verdad: se expira y su job (job-2) se reasigna con attempt 2.
		silent["n3"] = true
		reassigned := false
		for i := 0; i < 40 && !reassigned; i++ {
			round()
			l := c.Leader()
			if l == "" {
				continue
			}
			j, _ := stateOf(c, l).Job("job-2")
			reassigned = j.Attempt == 2 && j.Worker != nil && *j.Worker != "n3"
		}
		if !reassigned {
			t.Fatalf("[seed %d] el job de un worker mudo no se reasignó", seed)
		}
		c.Run(2 * time.Second)
		for _, id := range c.IDs {
			if c.Down[id] {
				continue
			}
			if err := stateOf(c, id).CheckInvariants(); err != nil {
				t.Fatalf("[seed %d] %s: %v", seed, id, err)
			}
		}
	}
}
