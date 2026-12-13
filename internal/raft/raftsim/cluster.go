// Package raftsim es el arnés de pruebas de Raft: un clúster completo sobre
// simnet + clock.Manual (reproducible por semilla) y un comprobador de
// invariantes que se ejecuta tras cada paso del reloj (docs/RAFT.md §15).
package raftsim

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"sort"
	"testing"
	"time"

	"github.com/John31415/storm/internal/clock"
	"github.com/John31415/storm/internal/raft"
	"github.com/John31415/storm/internal/simnet"
)

// Options configura el clúster de pruebas.
type Options struct {
	N          int
	Seed       int64
	Link       simnet.LinkConfig
	CheckEvery int // cada cuántos pasos de 1 ms corre el comprobador (1 = siempre)
	Tune       func(*raft.Config)
	// NewStore abre el almacenamiento de una réplica (se llama al crear y en cada
	// Restart). Si es nil se usa MemStorage, que conserva lo durable entre reinicios.
	NewStore func(id string) (raft.DurableView, error)
	// NewSM crea la máquina de estados de una réplica (en cada arranque). Si es nil,
	// la réplica solo registra lo aplicado. RecSM envuelve a la real y comprueba R5.
	NewSM func(id string) raft.StateMachine
}

// Applied es lo que una réplica aplicó a su máquina de estados.
type Applied struct {
	Index uint64
	Data  string
}

// RecSM registra lo aplicado; Apply devuelve el propio comando.
type RecSM struct {
	id      string
	c       *Cluster
	Applied []Applied
	Inner   raft.StateMachine // máquina de estados real (opcional)
}

func (s *RecSM) Apply(index uint64, data []byte) any {
	if n := len(s.Applied); n > 0 && index <= s.Applied[n-1].Index {
		s.c.T.Fatalf("[seed %d] %s aplicó el índice %d tras %d (orden roto)", s.c.Seed, s.id, index, s.Applied[n-1].Index)
	}
	s.Applied = append(s.Applied, Applied{index, string(data)})
	s.c.chk.onApply(s.c, s.id, index, data)
	if s.Inner != nil {
		return s.Inner.Apply(index, data)
	}
	return string(data)
}

func (s *RecSM) Has(data string) bool {
	for _, a := range s.Applied {
		if a.Data == data {
			return true
		}
	}
	return false
}

// Cluster es un grupo Raft de N réplicas sobre red simulada.
type Cluster struct {
	T      testing.TB
	Seed   int64
	Clk    *clock.Manual
	Net    *simnet.Network
	IDs    []string
	Nodes  map[string]*raft.Node
	Stores map[string]raft.DurableView
	SMs    map[string]*RecSM
	Down   map[string]bool

	opts     Options
	chk      *Checker
	step     int
	restarts map[string]int
}

type simTransport struct {
	c    *Cluster
	from string
}

func (t simTransport) Send(to string, m raft.Message) {
	t.c.checkSend(t.from, to, m)
	b, err := json.Marshal(m) // simnet no serializa: lo hacemos aquí
	if err != nil {
		t.c.T.Fatalf("marshal: %v", err)
	}
	t.c.Net.Send(t.from, to, b)
}

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// NewCluster crea y arranca N réplicas.
func NewCluster(t testing.TB, o Options) *Cluster {
	t.Helper()
	if o.N == 0 {
		o.N = 5
	}
	if o.CheckEvery == 0 {
		o.CheckEvery = 1
	}
	clk := clock.NewManual(time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC))
	c := &Cluster{
		T: t, Seed: o.Seed, Clk: clk, opts: o,
		Net:   simnet.New(clk, o.Seed, o.Link),
		Nodes: map[string]*raft.Node{}, Stores: map[string]raft.DurableView{},
		SMs: map[string]*RecSM{}, Down: map[string]bool{}, restarts: map[string]int{},
		chk: newChecker(),
	}
	for i := 1; i <= o.N; i++ {
		c.IDs = append(c.IDs, fmt.Sprintf("n%d", i))
	}
	for _, id := range c.IDs {
		id := id
		c.Stores[id] = c.openStore(id)
		c.Net.Register(id, func(from string, msg any) {
			var m raft.Message
			if err := json.Unmarshal(msg.([]byte), &m); err != nil {
				c.T.Fatalf("unmarshal: %v", err)
			}
			c.Nodes[id].Step(from, m)
		})
		c.start(id)
	}
	return c
}

func (c *Cluster) openStore(id string) raft.DurableView {
	if c.opts.NewStore != nil {
		st, err := c.opts.NewStore(id)
		if err != nil {
			c.T.Fatalf("abriendo el almacenamiento de %s: %v", id, err)
		}
		return st
	}
	if st, ok := c.Stores[id]; ok {
		return st
	}
	return raft.NewMemStorage()
}

func (c *Cluster) start(id string) {
	idx := 0
	for i, x := range c.IDs {
		if x == id {
			idx = i
		}
	}
	rnd := rand.New(rand.NewSource(c.Seed*1000 + int64(idx) + int64(c.restarts[id])*7919))
	cfg := raft.DefaultConfig(id, c.IDs, rnd)
	if c.opts.Tune != nil {
		c.opts.Tune(&cfg)
	}
	c.SMs[id] = &RecSM{id: id, c: c}
	if c.opts.NewSM != nil {
		c.SMs[id].Inner = c.opts.NewSM(id)
	}
	n, err := raft.New(cfg, c.Stores[id], simTransport{c, id}, c.SMs[id], c.Clk, discard())
	if err != nil {
		c.T.Fatalf("New(%s): %v", id, err)
	}
	c.Nodes[id] = n
	n.Start()
}

// Crash detiene la réplica (se pierde su memoria; el almacenamiento queda).
func (c *Cluster) Crash(id string) {
	c.Down[id] = true
	c.Net.SetDown(id, true)
	c.Nodes[id].Stop()
	c.Stores[id].Close()
}

// Restart reconstruye la réplica desde su almacenamiento durable.
func (c *Cluster) Restart(id string) {
	c.restarts[id]++
	c.Down[id] = false
	c.Net.SetDown(id, false)
	c.Stores[id] = c.openStore(id)
	c.start(id)
}

// Live devuelve las réplicas no caídas.
func (c *Cluster) Live() []string {
	var out []string
	for _, id := range c.IDs {
		if !c.Down[id] {
			out = append(out, id)
		}
	}
	return out
}

// Run avanza el reloj en pasos de 1 ms, comprobando invariantes.
func (c *Cluster) Run(d time.Duration) {
	for i := 0; i < int(d/time.Millisecond); i++ {
		c.tick()
	}
}

func (c *Cluster) tick() {
	c.Clk.Advance(time.Millisecond)
	c.step++
	if c.step%c.opts.CheckEvery == 0 {
		c.Check()
	}
}

// RunUntil avanza hasta que cond() sea cierta o pase max. Devuelve si se cumplió.
func (c *Cluster) RunUntil(max time.Duration, cond func() bool) bool {
	for i := 0; i < int(max/time.Millisecond); i++ {
		if cond() {
			return true
		}
		c.tick()
	}
	return cond()
}

// Leader devuelve el líder vivo de mayor mandato ("" si no hay).
func (c *Cluster) Leader() string {
	best, bt := "", uint64(0)
	for _, id := range c.Live() {
		in := c.Nodes[id].Inspect()
		if in.State == raft.Leader && in.Term >= bt {
			best, bt = id, in.Term
		}
	}
	return best
}

// StableLeader: hay un líder con su no-op confirmado y una mayoría de las
// réplicas vivas lo reconoce en su mandato.
func (c *Cluster) StableLeader() string {
	l := c.Leader()
	if l == "" {
		return ""
	}
	li := c.Nodes[l].Inspect()
	if li.CommitIndex < li.NoopIndex {
		return ""
	}
	agree := 0
	for _, id := range c.Live() {
		in := c.Nodes[id].Inspect()
		if in.Term == li.Term && in.LeaderID == l {
			agree++
		}
	}
	if agree*2 <= len(c.IDs) {
		return ""
	}
	return l
}

// WaitLeader espera un líder estable; falla el test si no aparece.
func (c *Cluster) WaitLeader(max time.Duration) string {
	c.T.Helper()
	var l string
	if !c.RunUntil(max, func() bool { l = c.StableLeader(); return l != "" }) {
		c.T.Fatalf("[seed %d] sin líder estable tras %v\n%s", c.Seed, max, c.dump())
	}
	return l
}

// Handle recoge el resultado de una propuesta.
type Handle struct {
	Data string
	Done bool
	Val  any
	Err  error
}

// Propose propone data en la réplica id.
func (c *Cluster) Propose(id, data string) *Handle {
	h := &Handle{Data: data}
	c.Nodes[id].Propose([]byte(data), func(v any, err error) { h.Done, h.Val, h.Err = true, v, err })
	return h
}

// ReadHandle recoge el resultado de una lectura ReadIndex.
type ReadHandle struct {
	Done bool
	Ran  bool // fn se ejecutó
	Err  error
}

func (c *Cluster) Read(id string, fn func()) *ReadHandle {
	h := &ReadHandle{}
	c.Nodes[id].Read(func() {
		h.Ran = true
		if fn != nil {
			fn()
		}
	}, func(err error) { h.Done, h.Err = true, err })
	return h
}

func (c *Cluster) dump() string {
	var b bytes.Buffer
	for _, id := range c.IDs {
		if c.Down[id] {
			fmt.Fprintf(&b, "  %s: CAÍDO\n", id)
			continue
		}
		in := c.Nodes[id].Inspect()
		fmt.Fprintf(&b, "  %s: %s term=%d leader=%q commit=%d applied=%d log=%d\n",
			id, in.State, in.Term, in.LeaderID, in.CommitIndex, in.LastApplied, len(in.Log))
	}
	b.WriteString(c.traceTail())
	return b.String()
}

func (c *Cluster) traceTail() string {
	var b bytes.Buffer
	tr := c.Net.Trace()
	if len(tr) > 12 {
		tr = tr[len(tr)-12:]
	}
	for _, e := range tr {
		fmt.Fprintf(&b, "  %s\n", e)
	}
	return b.String()
}

func sortedKeys(m map[uint64]raft.Entry) []uint64 {
	ks := make([]uint64, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Slice(ks, func(i, j int) bool { return ks[i] < ks[j] })
	return ks
}
