package raft_test

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/John31415/storm/internal/raft"
	"github.com/John31415/storm/internal/raft/raftsim"
	"github.com/John31415/storm/internal/simnet"
)

var calm = simnet.LinkConfig{Latency: time.Millisecond, Jitter: 2 * time.Millisecond}

// scaled: la suite completa usa `full` semillas; con -short, `short`.
func scaled(full, short int) []int64 {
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

func newCluster(t *testing.T, seed int64, link simnet.LinkConfig) *raftsim.Cluster {
	return raftsim.NewCluster(t, raftsim.Options{Seed: seed, Link: link, CheckEvery: 1})
}

// proposeUntilAcked reintenta contra el líder vigente hasta que la propuesta se confirme.
func proposeUntilAcked(t *testing.T, c *raftsim.Cluster, data string, max time.Duration) {
	t.Helper()
	deadline := c.Clk.Now().Add(max)
	for c.Clk.Now().Before(deadline) {
		l := c.Leader()
		if l == "" {
			c.Run(50 * time.Millisecond)
			continue
		}
		h := c.Propose(l, data)
		c.RunUntil(3*time.Second, func() bool { return h.Done })
		if h.Done && h.Err == nil {
			return
		}
		c.Run(100 * time.Millisecond)
	}
	t.Fatalf("[seed %d] %q no se confirmó en %v\n%v", c.Seed, data, max, c.Live())
}

// --- R1: a lo sumo un líder por mandato, con fallos aleatorios ---------------

func TestSingleLeaderPerTerm(t *testing.T) {
	for _, seed := range scaled(30, 6) {
		seed := seed
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) {
			link := simnet.LinkConfig{Latency: time.Millisecond, Jitter: 8 * time.Millisecond, Loss: 0.05, Duplicate: 0.05}
			c := raftsim.NewCluster(t, raftsim.Options{Seed: seed, Link: link, CheckEvery: 5})
			chaos(t, c, seed, 20*time.Second)
		})
	}
}

// chaos aplica un guion aleatorio (determinista por semilla) de caídas,
// reinicios, particiones y propuestas; el comprobador vigila todos los
// invariantes. Al final cura todo y exige: líder, convergencia, y que NINGÚN
// comando confirmado al cliente se haya perdido.
func chaos(t *testing.T, c *raftsim.Cluster, seed int64, d time.Duration) {
	rnd := rand.New(rand.NewSource(seed * 31))
	var acked []string
	var handles []*raftsim.Handle
	k := 0
	for el := time.Duration(0); el < d; el += 250 * time.Millisecond {
		switch rnd.Intn(8) {
		case 0:
			if len(c.Live()) > 3 {
				c.Crash(c.Live()[rnd.Intn(len(c.Live()))])
			}
		case 1:
			for _, id := range c.IDs {
				if c.Down[id] {
					c.Restart(id)
					break
				}
			}
		case 2:
			perm := rnd.Perm(len(c.IDs))
			var a, b []string
			for i, p := range perm {
				if i < 2 {
					a = append(a, c.IDs[p])
				} else {
					b = append(b, c.IDs[p])
				}
			}
			c.Net.Partition(a, b)
		case 3:
			c.Net.Heal()
		default:
			if l := c.Leader(); l != "" {
				k++
				handles = append(handles, c.Propose(l, fmt.Sprintf("cmd-%d-%d", seed, k)))
			}
		}
		c.Run(250 * time.Millisecond)
	}
	c.Net.Heal()
	for _, id := range c.IDs {
		if c.Down[id] {
			c.Restart(id)
		}
	}
	c.WaitLeader(30 * time.Second)
	c.Run(3 * time.Second)
	for _, h := range handles {
		if h.Done && h.Err == nil {
			acked = append(acked, h.Data)
		}
	}
	for _, id := range c.IDs {
		for _, data := range acked {
			if !c.SMs[id].Has(data) {
				t.Fatalf("[seed %d] comando confirmado al cliente y perdido: %q falta en %s", seed, data, id)
			}
		}
	}
	t.Logf("seed %d: %d propuestas, %d confirmadas", seed, len(handles), len(acked))
}

// --- progreso con mayoría ----------------------------------------------------

func TestProgressWithMajority(t *testing.T) {
	for _, seed := range scaled(10, 3) {
		c := newCluster(t, seed, calm)
		l := c.WaitLeader(10 * time.Second)
		// Caen dos réplicas, una de ellas el líder: quedan 3 = quórum.
		other := ""
		for _, id := range c.IDs {
			if id != l {
				other = id
				break
			}
		}
		c.Crash(l)
		c.Crash(other)
		proposeUntilAcked(t, c, "con-dos-caidas", 20*time.Second)
		// Cae un tercero: sin mayoría no se confirma nada.
		for _, id := range c.Live() {
			c.Crash(id)
			break
		}
		c.Run(3 * time.Second)
		if l := c.Leader(); l != "" {
			h := c.Propose(l, "sin-mayoria")
			c.Run(5 * time.Second)
			if h.Done && h.Err == nil {
				t.Fatalf("[seed %d] se confirmó una escritura con solo 2 de 5 réplicas", seed)
			}
			for _, id := range c.Live() {
				if c.SMs[id].Has("sin-mayoria") {
					t.Fatalf("[seed %d] %s aplicó un comando sin mayoría", seed, id)
				}
			}
		}
	}
}

// --- un líder aislado no confirma --------------------------------------------

func TestIsolatedLeaderCannotCommit(t *testing.T) {
	for _, seed := range scaled(10, 3) {
		c := newCluster(t, seed, calm)
		l := c.WaitLeader(10 * time.Second)
		var rest []string
		for _, id := range c.IDs {
			if id != l {
				rest = append(rest, id)
			}
		}
		c.Net.Partition([]string{l}, rest)
		h := c.Propose(l, "desde-el-aislado")
		rd := c.Read(l, nil)

		// CheckQuorum: el líder aislado abdica en <= 2*ElectionMin.
		c.Run(1500 * time.Millisecond)
		if st := c.Nodes[l].Inspect().State; st == raft.Leader {
			t.Fatalf("[seed %d] el líder aislado sigue siendo líder tras 1,5 s", seed)
		}
		c.Run(3 * time.Second)
		if h.Done && h.Err == nil {
			t.Fatalf("[seed %d] el líder aislado confirmó una escritura", seed)
		}
		if rd.Ran {
			t.Fatalf("[seed %d] el líder aislado sirvió una lectura (no linealizable)", seed)
		}
		for _, id := range c.IDs {
			if c.SMs[id].Has("desde-el-aislado") {
				t.Fatalf("[seed %d] %s aplicó una entrada que nunca tuvo mayoría", seed, id)
			}
		}
		// La mayoría sigue: elige líder y confirma.
		var l2 string
		if !c.RunUntil(10*time.Second, func() bool {
			for _, id := range rest {
				if in := c.Nodes[id].Inspect(); in.State == raft.Leader && in.CommitIndex >= in.NoopIndex {
					l2 = id
					return true
				}
			}
			return false
		}) {
			t.Fatalf("[seed %d] la mayoría no eligió líder", seed)
		}
		h2 := c.Propose(l2, "desde-la-mayoria")
		c.RunUntil(3*time.Second, func() bool { return h2.Done })
		if !h2.Done || h2.Err != nil {
			t.Fatalf("[seed %d] la mayoría no confirmó: %+v", seed, h2)
		}
		// Heal: converge y la entrada del aislado no existe en ningún log.
		c.Net.Heal()
		c.Run(5 * time.Second)
		for _, id := range c.IDs {
			if c.SMs[id].Has("desde-el-aislado") {
				t.Fatalf("[seed %d] %s aplicó la entrada del aislado tras Heal", seed, id)
			}
			if !c.SMs[id].Has("desde-la-mayoria") {
				t.Fatalf("[seed %d] %s no convergió tras Heal", seed, id)
			}
		}
	}
}

// --- logs divergentes se reparan tras Heal -----------------------------------

func TestDivergentLogsRepairedAfterHeal(t *testing.T) {
	for _, seed := range scaled(10, 3) {
		c := newCluster(t, seed, calm)
		l := c.WaitLeader(10 * time.Second)
		proposeUntilAcked(t, c, "base-1", 5*time.Second)
		proposeUntilAcked(t, c, "base-2", 5*time.Second)
		l = c.Leader()
		var rest []string
		for _, id := range c.IDs {
			if id != l {
				rest = append(rest, id)
			}
		}
		c.Net.Partition([]string{l}, rest)
		for i := 0; i < 3; i++ {
			c.Propose(l, fmt.Sprintf("divergente-%d", i))
		}
		c.Run(10 * time.Millisecond)
		before := len(c.Nodes[l].Inspect().Log)

		var l2 string
		c.RunUntil(10*time.Second, func() bool {
			for _, id := range rest {
				if in := c.Nodes[id].Inspect(); in.State == raft.Leader && in.CommitIndex >= in.NoopIndex {
					l2 = id
					return true
				}
			}
			return false
		})
		if l2 == "" {
			t.Fatalf("[seed %d] sin líder en la mayoría", seed)
		}
		for i := 0; i < 5; i++ {
			h := c.Propose(l2, fmt.Sprintf("mayoria-%d", i))
			c.RunUntil(3*time.Second, func() bool { return h.Done })
			if h.Err != nil {
				t.Fatalf("[seed %d] %v", seed, h.Err)
			}
		}
		// Precondición: el aislado tenía entradas propias que la mayoría no tiene.
		if in := c.Nodes[l].Inspect(); len(in.Log) < before || before < 3 {
			t.Fatalf("[seed %d] el escenario no creó divergencia (log aislado %d)", seed, before)
		}
		c.Net.Heal()
		c.Run(8 * time.Second)

		ref := c.Nodes[c.Leader()].Inspect().Log
		for _, id := range c.IDs {
			in := c.Nodes[id].Inspect()
			if len(in.Log) != len(ref) {
				t.Fatalf("[seed %d] %s tiene %d entradas, el líder %d", seed, id, len(in.Log), len(ref))
			}
			for _, e := range in.Log {
				if string(e.Data) != "" && len(e.Data) > 10 && string(e.Data[:10]) == "divergente" {
					t.Fatalf("[seed %d] %s conserva una entrada divergente: %q", seed, id, e.Data)
				}
			}
		}
	}
}

// --- pérdida y duplicados ----------------------------------------------------

func TestLossAndDuplicatesStillConverge(t *testing.T) {
	link := simnet.LinkConfig{Latency: time.Millisecond, Jitter: 20 * time.Millisecond, Loss: 0.3, Duplicate: 0.3}
	for _, seed := range scaled(15, 4) {
		c := raftsim.NewCluster(t, raftsim.Options{Seed: seed, Link: link, CheckEvery: 5})
		c.WaitLeader(60 * time.Second)
		for i := 0; i < 10; i++ {
			proposeUntilAcked(t, c, fmt.Sprintf("p-%d", i), 60*time.Second)
		}
		c.Run(10 * time.Second)
		for _, id := range c.IDs {
			for i := 0; i < 10; i++ {
				if !c.SMs[id].Has(fmt.Sprintf("p-%d", i)) {
					t.Fatalf("[seed %d] %s no aplicó p-%d", seed, id, i)
				}
			}
		}
	}
}

// --- reinicio de todas las réplicas ------------------------------------------

func TestRestartRecoversTermVoteAndLog(t *testing.T) {
	for _, seed := range scaled(10, 3) {
		c := newCluster(t, seed, calm)
		c.WaitLeader(10 * time.Second)
		for i := 0; i < 3; i++ {
			proposeUntilAcked(t, c, fmt.Sprintf("antes-%d", i), 5*time.Second)
		}
		termBefore := c.Nodes[c.Leader()].Inspect().Term
		for _, id := range c.IDs {
			c.Crash(id)
		}
		c.Run(time.Second)
		for _, id := range c.IDs {
			c.Restart(id)
		}
		l := c.WaitLeader(20 * time.Second)
		if in := c.Nodes[l].Inspect(); in.Term <= termBefore {
			t.Fatalf("[seed %d] el mandato no creció tras reiniciar todo: %d -> %d", seed, termBefore, in.Term)
		}
		proposeUntilAcked(t, c, "despues", 5*time.Second)
		c.Run(2 * time.Second)
		for _, id := range c.IDs {
			for _, d := range []string{"antes-0", "antes-1", "antes-2", "despues"} {
				if !c.SMs[id].Has(d) {
					t.Fatalf("[seed %d] %s perdió %q tras reiniciar todo", seed, id, d)
				}
			}
		}
	}
}

// --- lecturas ----------------------------------------------------------------

func TestReadSeesAcknowledgedWrite(t *testing.T) {
	c := newCluster(t, 1, calm)
	l := c.WaitLeader(10 * time.Second)
	h := c.Propose(l, "x")
	c.RunUntil(3*time.Second, func() bool { return h.Done })
	if h.Err != nil {
		t.Fatal(h.Err)
	}
	seen := false
	rd := c.Read(l, func() { seen = c.SMs[l].Has("x") })
	c.RunUntil(3*time.Second, func() bool { return rd.Done })
	if !rd.Ran || rd.Err != nil || !seen {
		t.Fatalf("lectura tras escritura confirmada: ran=%v err=%v seen=%v", rd.Ran, rd.Err, seen)
	}
	// Una lectura en un seguidor se rechaza.
	for _, id := range c.IDs {
		if id != l {
			r := c.Read(id, nil)
			if !r.Done || r.Err != raft.ErrNotLeader {
				t.Fatalf("lectura en seguidor debe dar ErrNotLeader, dio %+v", r)
			}
			break
		}
	}
}

// --- distribución del tiempo de conmutación (PREDICCIÓN, no garantía) ---------

func TestFailoverTimeDistribution(t *testing.T) {
	n := 200
	if testing.Short() {
		n = 40
	}
	var ds []time.Duration
	for _, seed := range seeds(n) {
		c := raftsim.NewCluster(t, raftsim.Options{Seed: seed, Link: calm, CheckEvery: 1000})
		l := c.WaitLeader(10 * time.Second)
		c.Run(500 * time.Millisecond)
		t0 := c.Clk.Now()
		c.Crash(l)
		if !c.RunUntil(10*time.Second, func() bool { return c.StableLeader() != "" }) {
			t.Fatalf("[seed %d] sin nuevo líder estable", seed)
		}
		ds = append(ds, c.Clk.Now().Sub(t0))
	}
	sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
	med, p95, max := ds[len(ds)/2], ds[len(ds)*95/100], ds[len(ds)-1]
	t.Logf("conmutación sobre %d semillas: mediana=%v p95=%v max=%v", n, med, p95, max)
	// Nota: «estable» incluye que la mayoría reconozca al líder y que su no-op esté confirmado.
	if med > time.Second || max > 3*time.Second {
		t.Fatalf("la predicción de RAFT.md §6 no se cumple: mediana=%v (<=1s) max=%v (<=3s)", med, max)
	}
}

// --- los mismos escenarios, con el WAL en ficheros reales ----------------------

func fileCluster(t *testing.T, seed int64, link simnet.LinkConfig, check int) *raftsim.Cluster {
	root := t.TempDir()
	peers := []string{"n1", "n2", "n3", "n4", "n5"}
	return raftsim.NewCluster(t, raftsim.Options{Seed: seed, Link: link, CheckEvery: check,
		NewStore: func(id string) (raft.DurableView, error) {
			return raft.OpenFileStorage(filepath.Join(root, id), id, peers, nil)
		}})
}

func TestRestartRecoversWithFileWAL(t *testing.T) {
	if testing.Short() {
		t.Skip("usa ficheros y fsync reales")
	}
	for _, seed := range seeds(4) {
		c := fileCluster(t, seed, calm, 1)
		c.WaitLeader(10 * time.Second)
		for i := 0; i < 3; i++ {
			proposeUntilAcked(t, c, fmt.Sprintf("antes-%d", i), 5*time.Second)
		}
		termBefore := c.Nodes[c.Leader()].Inspect().Term
		for _, id := range c.IDs {
			c.Crash(id)
		}
		c.Run(time.Second)
		for _, id := range c.IDs {
			c.Restart(id) // reabre cada WAL desde disco
		}
		l := c.WaitLeader(20 * time.Second)
		if in := c.Nodes[l].Inspect(); in.Term <= termBefore {
			t.Fatalf("[seed %d] el mandato no creció tras reiniciar todo: %d -> %d", seed, termBefore, in.Term)
		}
		proposeUntilAcked(t, c, "despues", 5*time.Second)
		c.Run(2 * time.Second)
		for _, id := range c.IDs {
			for _, d := range []string{"antes-0", "antes-1", "antes-2", "despues"} {
				if !c.SMs[id].Has(d) {
					t.Fatalf("[seed %d] %s perdió %q tras reiniciar todo con WAL en fichero", seed, id, d)
				}
			}
		}
	}
}

func TestChaosWithFileWAL(t *testing.T) {
	if testing.Short() {
		t.Skip("usa ficheros y fsync reales")
	}
	for _, seed := range seeds(3) {
		seed := seed
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) {
			link := simnet.LinkConfig{Latency: time.Millisecond, Jitter: 8 * time.Millisecond, Loss: 0.05, Duplicate: 0.05}
			chaos(t, fileCluster(t, seed, link, 5), seed, 12*time.Second)
		})
	}
}
