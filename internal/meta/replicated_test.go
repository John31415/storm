package meta_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/John31415/storm/internal/meta"
	"github.com/John31415/storm/internal/raft"
	"github.com/John31415/storm/internal/raft/raftsim"
	"github.com/John31415/storm/internal/simnet"
)

func jsonMarshal(v any) ([]byte, error) { return json.Marshal(v) }

func metaCluster(t *testing.T, seed int64) *raftsim.Cluster {
	link := simnet.LinkConfig{Latency: time.Millisecond, Jitter: 6 * time.Millisecond, Loss: 0.03, Duplicate: 0.03}
	return raftsim.NewCluster(t, raftsim.Options{Seed: seed, Link: link, CheckEvery: 5,
		NewSM: func(string) raft.StateMachine { return meta.NewState() }})
}

func stateOf(c *raftsim.Cluster, id string) *meta.State { return c.SMs[id].Inner.(*meta.State) }

// client reintenta LA MISMA petición (mismos bytes, mismo id) hasta recibir un
// resultado determinista (aceptado o rechazado por la máquina de estados). Un
// not_leader, un timeout o un liderazgo perdido son «resultado desconocido» (RAFT.md
// §11): se reintenta, y es seguro porque todo comando es idempotente.
type client struct {
	t       *testing.T
	c       *raftsim.Cluster
	rnd     *rand.Rand
	tries   int
	crashes int
}

func (cl *client) do(cmd any, chaos bool) meta.Result {
	cl.t.Helper()
	data, err := meta.Encode(cmd)
	if err != nil {
		cl.t.Fatal(err)
	}
	for attempt := 0; attempt < 60; attempt++ {
		l := cl.c.Leader()
		if l == "" {
			cl.c.Run(50 * time.Millisecond)
			continue
		}
		cl.tries++
		h := cl.c.Propose(l, string(data))
		if chaos && attempt == 0 && len(cl.c.Live()) > 3 && cl.rnd.Intn(2) == 0 {
			// Mata al líder justo tras proponer: la entrada pudo replicarse y confirmarse
			// sin que el cliente llegue a verlo (respuesta perdida, F8).
			cl.c.Run(time.Duration(cl.rnd.Intn(5)) * time.Millisecond)
			cl.c.Crash(l)
			cl.crashes++
		}
		cl.c.RunUntil(3*time.Second, func() bool { return h.Done })
		if h.Done && h.Err == nil {
			return h.Val.(meta.Result)
		}
		for _, id := range cl.c.IDs { // reinicia a los caídos de vez en cuando
			if cl.c.Down[id] && cl.rnd.Intn(2) == 0 {
				cl.c.Restart(id)
			}
		}
		cl.c.Run(100 * time.Millisecond)
	}
	cl.t.Fatalf("[seed %d] %T sin resultado tras 60 intentos", cl.c.Seed, cmd)
	return meta.Result{}
}

func (cl *client) ok(cmd any, chaos bool) meta.Result {
	cl.t.Helper()
	r := cl.do(cmd, chaos)
	if r.Err != nil {
		cl.t.Fatalf("[seed %d] %T rechazado: %v", cl.c.Seed, cmd, r.Err)
	}
	return r
}

// Envío exactamente una vez de jobs a través de caídas del líder: cada job se
// reintenta con el mismo id hasta confirmarse; al final hay exactamente un job por
// id, todo el ciclo termina, y las cinco réplicas tienen el MISMO estado.
func TestReplicatedJobLifecycleExactlyOnceAcrossLeaderCrashes(t *testing.T) {
	dupEntries, crashes := 0, 0
	for _, seed := range scaledSeeds(10, 4) {
		c := metaCluster(t, seed)
		c.WaitLeader(15 * time.Second)
		cl := &client{t: t, c: c, rnd: rand.New(rand.NewSource(seed))}
		cl.ok(meta.CreateDataset{ID: "d-1", Name: "auto-mpg", Path: "mpg.csv", Format: "csv", SizeBytes: 8, At: T0}, false)
		cl.ok(meta.Register{NodeID: "n1", Addr: "n1:7003", CPUs: 2, Slots: 1, Nonce: "n1-a", At: T0}, true) // incarnation 1

		const nJobs = 10
		for i := 0; i < nJobs; i++ {
			id := fmt.Sprintf("job-%d", i)
			cl.ok(meta.CreateJob{ID: id, DatasetID: "d-1", Algorithm: "linear_regression", At: T0}, true)
			a := cl.ok(meta.Assign{JobID: id, Worker: "n1", WorkerIncarnation: 1, FromAttempt: 0, At: T0}, true)
			cl.ok(meta.Started{JobID: id, Attempt: a.Job.Attempt, NodeID: "n1", Incarnation: 1, At: T0}, true)
			cl.ok(meta.Commit{JobID: id, Attempt: a.Job.Attempt, NodeID: "n1", Incarnation: 1, Artifact: art("models/" + id + "/1/model.joblib"),
				Metrics: map[string]any{"r2": 0.8}, At: T0}, true)
		}

		c.Net.Heal()
		for _, id := range c.IDs {
			if c.Down[id] {
				c.Restart(id)
			}
		}
		c.WaitLeader(30 * time.Second)
		c.Run(5 * time.Second)

		ref := stateOf(c, c.IDs[0])
		for _, id := range c.IDs {
			s := stateOf(c, id)
			if err := s.CheckInvariants(); err != nil {
				t.Fatalf("[seed %d] %s: %v", seed, id, err)
			}
			if !bytes.Equal(ref.Dump(), s.Dump()) {
				t.Fatalf("[seed %d] %s diverge de %s:\n%s\n%s", seed, id, c.IDs[0], s.Dump(), ref.Dump())
			}
		}
		jobs := ref.Jobs()
		if len(jobs) != nJobs {
			t.Fatalf("[seed %d] %d jobs, esperaba exactamente %d", seed, len(jobs), nJobs)
		}
		for _, j := range jobs {
			if j.Status != meta.StatusSucceeded || j.Attempt != 1 {
				t.Fatalf("[seed %d] %s: %s attempt=%d (un reintento saltó un attempt o duplicó algo)", seed, j.ID, j.Status, j.Attempt)
			}
		}
		ms := ref.Models("auto-mpg-linear_regression")
		if len(ms) != nJobs {
			t.Fatalf("[seed %d] %d modelos", seed, len(ms))
		}
		for i, m := range ms {
			if m.Version != i+1 || m.IsActive != (i == nJobs-1) {
				t.Fatalf("[seed %d] modelo %d: versión %d activo=%v", seed, i, m.Version, m.IsActive)
			}
		}
		// ¿Hubo duplicados en el log? (si no, el test no ejercitaría el reintento)
		for _, e := range c.Nodes[c.Leader()].Inspect().Log {
			if e.Kind == raft.KindCommand && bytes.Contains(e.Data, []byte(`"type":"create_job"`)) {
				dupEntries++
			}
		}
		dupEntries -= nJobs
		crashes += cl.crashes
	}
	t.Logf("líderes caídos tras proponer=%d; entradas create_job duplicadas en los logs=%d", crashes, dupEntries)
	if crashes == 0 || dupEntries == 0 {
		t.Fatalf("el escenario no produjo reintentos con resultado desconocido (crashes=%d, duplicados=%d): el test sería vacío", crashes, dupEntries)
	}
}

func scaledSeeds(full, short int) []int64 {
	if testing.Short() {
		return seeds(short)
	}
	return seeds(full)
}

func seeds(n int) []int64 {
	s := make([]int64, n)
	for i := range s {
		s[i] = int64(i + 1)
	}
	return s
}

func TestUnusedRaftImport(t *testing.T) { var _ raft.StateMachine = meta.NewState() }
