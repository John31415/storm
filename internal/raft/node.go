package raft

import (
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/John31415/storm/internal/clock"
)

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string { return [...]string{"follower", "candidate", "leader"}[s] }

// Inspection es una copia del estado interno, SOLO para tests y diagnóstico.
type Inspection struct {
	ID          string
	State       State
	Term        uint64
	VotedFor    string
	LeaderID    string
	Log         []Entry
	CommitIndex uint64
	LastApplied uint64
	NoopIndex   uint64
	Halted      bool
}

// Status es una vista ligera del estado (sin copiar el log), para la capa HTTP.
type Status struct {
	ID          string
	State       State
	Term        uint64
	LeaderID    string // "" si no se conoce
	CommitIndex uint64
	LastApplied uint64
	LastIndex   uint64
	Halted      bool
}

// Status devuelve el estado actual sin copiar el log.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{ID: n.cfg.ID, State: n.state, Term: n.term, LeaderID: n.leaderID,
		CommitIndex: n.commitIndex, LastApplied: n.lastApplied, LastIndex: n.lastIndex(), Halted: n.halted}
}

// ReadStale ejecuta fn bajo el cerrojo sobre el estado LOCAL, sin confirmar el
// liderazgo: sirve cualquier rol y puede devolver datos obsoletos. Solo para
// diagnóstico (PROTOCOLO §3, ?consistency=stale).
func (n *Node) ReadStale(fn func()) {
	n.mu.Lock()
	defer n.mu.Unlock()
	fn()
}

type proposal struct {
	term  uint64
	cb    func(any, error)
	timer clock.Timer
}

type readReq struct {
	readIndex, seq uint64
	fn             func()
	cb             func(error)
	timer          clock.Timer
}

// Node es una réplica Raft. Todos los eventos entran por métodos que toman mu;
// los callbacks (cb, fn) se invocan DENTRO del cerrojo y no deben llamar de
// vuelta al Node (el handler HTTP los convierte en canales).
type Node struct {
	cfg    Config
	st     Storage
	tr     Transport
	sm     StateMachine
	clk    clock.Clock
	log    *slog.Logger
	quorum int
	peers  []string // los demás miembros, ordenados

	mu       sync.Mutex
	state    State
	term     uint64
	votedFor string
	leaderID string
	entries  []Entry // entries[i] tiene Index i+1

	commitIndex, lastApplied uint64

	votes        map[string]bool
	nextIndex    map[string]uint64
	matchIndex   map[string]uint64 // incluye al propio líder
	recentActive map[string]bool
	ackSeq       map[string]uint64
	seq          uint64
	noopIndex    uint64

	pending map[uint64]*proposal
	reads   []*readReq

	halted, stopped bool

	// Persistencia pendiente del evento en curso; persist() la vuelca con UN fsync.
	dirtyHS    bool
	truncFrom  uint64
	newEntries []Entry

	electionT, heartbeatT, checkT       clock.Timer
	electionGen, heartbeatGen, checkGen uint64
}

// New reconstruye la réplica desde su almacenamiento. Empieza como seguidor.
func New(cfg Config, st Storage, tr Transport, sm StateMachine, clk clock.Clock, log *slog.Logger) (*Node, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	hs, es, err := st.Load()
	if err != nil {
		return nil, fmt.Errorf("raft: cargando estado: %w", err)
	}
	for i, e := range es {
		if e.Index != uint64(i+1) {
			return nil, fmt.Errorf("raft: log con hueco en la posición %d (índice %d)", i+1, e.Index)
		}
	}
	if log == nil {
		log = slog.Default()
	}
	n := &Node{
		cfg: cfg, st: st, tr: tr, sm: sm, clk: clk,
		log:    log.With("module", "raft"), // node_id y component ya vienen del logger del proceso
		quorum: len(cfg.Peers)/2 + 1,
		term:   hs.Term, votedFor: hs.VotedFor,
		entries: es,
		pending: map[uint64]*proposal{},
	}
	for _, p := range cfg.Peers {
		if p != cfg.ID {
			n.peers = append(n.peers, p)
		}
	}
	sort.Strings(n.peers)
	return n, nil
}

// Start arma el temporizador de elección.
func (n *Node) Start() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.resetElection()
}

// Stop detiene la réplica: cancela temporizadores y falla lo pendiente.
func (n *Node) Stop() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.stopped = true
	n.stopTimers()
	n.failPending(ErrStopped)
}

// Inspect devuelve una copia del estado (tests y diagnóstico).
func (n *Node) Inspect() Inspection {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Inspection{
		ID: n.cfg.ID, State: n.state, Term: n.term, VotedFor: n.votedFor, LeaderID: n.leaderID,
		Log: append([]Entry(nil), n.entries...), CommitIndex: n.commitIndex, LastApplied: n.lastApplied,
		NoopIndex: n.noopIndex, Halted: n.halted,
	}
}

// --- utilidades -------------------------------------------------------------

func (n *Node) lastIndex() uint64 { return uint64(len(n.entries)) }

func (n *Node) termAt(i uint64) uint64 {
	if i == 0 || i > n.lastIndex() {
		return 0
	}
	return n.entries[i-1].Term
}

func (n *Node) isMember(id string) bool {
	for _, p := range n.cfg.Peers {
		if p == id {
			return true
		}
	}
	return false
}

func (n *Node) dead() bool { return n.halted || n.stopped }

// persist vuelca lo pendiente con un solo Save (fsync). Debe llamarse ANTES de
// enviar cualquier mensaje que dependa de ese estado. Si falla, la réplica se detiene.
func (n *Node) persist() bool {
	if n.halted {
		return false
	}
	if !n.dirtyHS && n.truncFrom == 0 && len(n.newEntries) == 0 {
		return true
	}
	var hs *HardState
	if n.dirtyHS {
		hs = &HardState{Term: n.term, VotedFor: n.votedFor}
	}
	err := n.st.Save(hs, n.truncFrom, n.newEntries)
	n.dirtyHS, n.truncFrom, n.newEntries = false, 0, nil
	if err != nil {
		n.halt(err)
		return false
	}
	return true
}

func (n *Node) halt(err error) {
	n.halted = true
	n.stopTimers()
	n.log.Error("raft_halted", "error", err.Error())
	n.failPending(ErrHalted)
	if n.cfg.OnHalt != nil {
		n.cfg.OnHalt(err)
	}
}

func (n *Node) send(to string, m Message) { n.tr.Send(to, m) }

// --- temporizadores (con generación: un callback viejo no hace nada) ---------

func (n *Node) stopTimers() {
	n.electionGen++
	n.heartbeatGen++
	n.checkGen++
	for _, t := range []clock.Timer{n.electionT, n.heartbeatT, n.checkT} {
		if t != nil {
			t.Stop()
		}
	}
}

func (n *Node) resetElection() {
	if n.electionT != nil {
		n.electionT.Stop()
	}
	n.electionGen++
	gen := n.electionGen
	span := int64(n.cfg.ElectionMax - n.cfg.ElectionMin)
	d := n.cfg.ElectionMin + time.Duration(n.cfg.Rand.Int63n(span))
	n.electionT = n.clk.AfterFunc(d, func() { n.onElection(gen) })
}

func (n *Node) armHeartbeat() {
	if n.heartbeatT != nil {
		n.heartbeatT.Stop()
	}
	n.heartbeatGen++
	gen := n.heartbeatGen
	n.heartbeatT = n.clk.AfterFunc(n.cfg.HeartbeatInterval, func() { n.onHeartbeat(gen) })
}

func (n *Node) armCheck() {
	if !n.cfg.CheckQuorum {
		return
	}
	if n.checkT != nil {
		n.checkT.Stop()
	}
	n.checkGen++
	gen := n.checkGen
	n.checkT = n.clk.AfterFunc(n.cfg.ElectionMin, func() { n.onCheckQuorum(gen) })
}

func (n *Node) onElection(gen uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if gen != n.electionGen || n.dead() || n.state == Leader {
		return
	}
	n.leaderID = "" // sin contacto durante un timeout: la pista de líder ya no vale (§10)
	n.becomeCandidate()
}

func (n *Node) onHeartbeat(gen uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if gen != n.heartbeatGen || n.dead() || n.state != Leader {
		return
	}
	n.seq++
	n.broadcast()
	n.armHeartbeat()
}

// onCheckQuorum: el líder que no oyó a una mayoría en el último periodo abdica.
func (n *Node) onCheckQuorum(gen uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if gen != n.checkGen || n.dead() || n.state != Leader {
		return
	}
	active := 1
	for _, p := range n.peers {
		if n.recentActive[p] {
			active++
		}
		n.recentActive[p] = false
	}
	if active < n.quorum {
		n.log.Warn("check_quorum_stepdown", "term", n.term, "active", active)
		n.becomeFollower(n.term, "")
		n.persist()
		return
	}
	n.armCheck()
}

// --- transiciones ------------------------------------------------------------

func (n *Node) becomeFollower(term uint64, leader string) {
	prev := n.state
	if term > n.term {
		n.term, n.votedFor, n.dirtyHS = term, "", true
	}
	n.state, n.leaderID, n.votes = Follower, leader, nil
	if prev == Leader {
		n.heartbeatGen++
		n.checkGen++
		for _, t := range []clock.Timer{n.heartbeatT, n.checkT} {
			if t != nil {
				t.Stop()
			}
		}
		n.failPending(ErrLeadershipLost)
	}
	if prev != Follower {
		n.resetElection()
	}
	n.log.Info("became_follower", "term", n.term, "leader", leader, "from", prev.String())
}

func (n *Node) becomeCandidate() {
	n.state, n.leaderID = Candidate, ""
	n.term++
	n.votedFor = n.cfg.ID
	n.dirtyHS = true
	n.votes = map[string]bool{n.cfg.ID: true}
	n.log.Info("became_candidate", "term", n.term)
	if !n.persist() {
		return
	}
	n.resetElection()
	if len(n.votes) >= n.quorum {
		n.becomeLeader()
		return
	}
	last := n.lastIndex()
	for _, p := range n.peers {
		n.send(p, Message{Type: MsgVote, Term: n.term, LastLogIndex: last, LastLogTerm: n.termAt(last)})
	}
}

func (n *Node) becomeLeader() {
	n.state, n.leaderID = Leader, n.cfg.ID
	n.electionGen++
	if n.electionT != nil {
		n.electionT.Stop()
	}
	last := n.lastIndex()
	n.nextIndex = map[string]uint64{}
	n.matchIndex = map[string]uint64{}
	n.recentActive = map[string]bool{}
	n.ackSeq = map[string]uint64{}
	for _, p := range n.peers {
		n.nextIndex[p] = last + 1
	}
	// No-op del mandato (§8): permite confirmar lo anterior y sirve lecturas.
	noop := Entry{Index: last + 1, Term: n.term, Kind: KindNoop}
	n.entries = append(n.entries, noop)
	n.newEntries = append(n.newEntries, noop)
	n.noopIndex = noop.Index
	if !n.persist() {
		return
	}
	n.matchIndex[n.cfg.ID] = noop.Index
	n.log.Info("became_leader", "term", n.term, "noop_index", noop.Index)
	n.armHeartbeat()
	n.armCheck()
	n.seq++
	n.broadcast()
	n.maybeCommit()
}

// --- entrada de mensajes -----------------------------------------------------

// Step procesa un mensaje de otra réplica.
func (n *Node) Step(from string, m Message) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.dead() || !n.isMember(from) || from == n.cfg.ID {
		return
	}
	if m.Term > n.term {
		n.becomeFollower(m.Term, "")
	}
	switch m.Type {
	case MsgVote:
		n.handleVote(from, m)
	case MsgAppend:
		n.handleAppend(from, m)
	case MsgVoteResp:
		n.handleVoteResp(from, m)
	case MsgAppendResp:
		n.handleAppendResp(from, m)
	}
	n.persist() // red de seguridad: un cambio de mandato sin respuesta también es durable
}

func (n *Node) handleVote(from string, m Message) {
	if m.Term < n.term {
		n.log.Info("vote_denied", "term", n.term, "peer", from, "reason", "stale_term", "cand_term", m.Term)
		n.send(from, Message{Type: MsgVoteResp, Term: n.term})
		return
	}
	last := n.lastIndex()
	lastTerm := n.termAt(last)
	upToDate := m.LastLogTerm > lastTerm || (m.LastLogTerm == lastTerm && m.LastLogIndex >= last)
	if (n.votedFor == "" || n.votedFor == from) && upToDate {
		if n.votedFor != from {
			n.votedFor, n.dirtyHS = from, true
		}
		if !n.persist() { // el voto es durable ANTES de comunicarlo
			return
		}
		n.resetElection()
		n.log.Info("vote_granted", "term", n.term, "peer", from)
		n.send(from, Message{Type: MsgVoteResp, Term: n.term, VoteGranted: true})
		return
	}
	reason := "log_behind"
	if !(n.votedFor == "" || n.votedFor == from) {
		reason = "already_voted"
	}
	n.log.Info("vote_denied", "term", n.term, "peer", from, "reason", reason,
		"cand_last_term", m.LastLogTerm, "cand_last_index", m.LastLogIndex,
		"my_last_term", lastTerm, "my_last_index", last)
	if !n.persist() {
		return
	}
	n.send(from, Message{Type: MsgVoteResp, Term: n.term})
}

func (n *Node) handleVoteResp(from string, m Message) {
	if n.state != Candidate || m.Term != n.term || !m.VoteGranted {
		return
	}
	n.votes[from] = true
	if len(n.votes) >= n.quorum {
		n.becomeLeader()
	}
}

func (n *Node) handleAppend(from string, m Message) {
	reply := func(r Message) {
		r.Type, r.Term, r.Seq = MsgAppendResp, n.term, m.Seq
		n.send(from, r)
	}
	if m.Term < n.term {
		reply(Message{})
		return
	}
	if n.state == Leader {
		n.log.Error("two_leaders_same_term", "term", n.term, "other", from)
		return
	}
	if n.state == Candidate {
		n.becomeFollower(n.term, from)
	}
	n.leaderID = from
	n.resetElection()

	last := n.lastIndex()
	if m.PrevLogIndex > last { // al seguidor le faltan entradas
		if !n.persist() {
			return
		}
		reply(Message{ConflictIndex: last + 1})
		return
	}
	if t := n.termAt(m.PrevLogIndex); t != m.PrevLogTerm { // conflicto en prev: retroceso rápido
		ci := m.PrevLogIndex
		for ci > 1 && n.termAt(ci-1) == t {
			ci--
		}
		if !n.persist() {
			return
		}
		reply(Message{ConflictTerm: t, ConflictIndex: ci})
		return
	}
	// Anexar: solo se trunca ante conflicto REAL (mismo índice, otro mandato).
	for i, e := range m.Entries {
		idx := m.PrevLogIndex + 1 + uint64(i)
		if e.Index != idx {
			n.log.Warn("append_bad_index", "want", idx, "got", e.Index)
			break
		}
		if idx <= n.lastIndex() {
			if n.termAt(idx) == e.Term {
				continue // ya la tenemos (duplicado)
			}
			if idx <= n.commitIndex {
				panic(fmt.Sprintf("raft: un líder pide truncar la entrada confirmada %d", idx))
			}
			n.entries = n.entries[:idx-1]
			n.truncFrom = idx
			n.newEntries = nil
		}
		n.entries = append(n.entries, e)
		n.newEntries = append(n.newEntries, e)
	}
	if !n.persist() { // lo aceptado es durable ANTES de confirmarlo al líder
		return
	}
	lastNew := m.PrevLogIndex + uint64(len(m.Entries))
	if m.LeaderCommit > n.commitIndex {
		c := min(m.LeaderCommit, lastNew)
		if c > n.commitIndex {
			n.commitIndex = c
			n.applyCommitted()
		}
	}
	reply(Message{Success: true, MatchIndex: lastNew})
}

func (n *Node) handleAppendResp(from string, m Message) {
	if n.state != Leader || m.Term != n.term {
		return
	}
	n.recentActive[from] = true
	if m.Seq > n.ackSeq[from] {
		n.ackSeq[from] = m.Seq
	}
	if m.Success {
		if m.MatchIndex > n.matchIndex[from] {
			n.matchIndex[from] = m.MatchIndex
		}
		if next := m.MatchIndex + 1; next > n.nextIndex[from] {
			n.nextIndex[from] = next
		}
		n.maybeCommit()
		if n.nextIndex[from] <= n.lastIndex() {
			n.sendAppend(from)
		}
	} else {
		next := m.ConflictIndex
		if m.ConflictTerm != 0 {
			for i := n.lastIndex(); i >= 1; i-- {
				t := n.entries[i-1].Term
				if t == m.ConflictTerm {
					next = i + 1
					break
				}
				if t < m.ConflictTerm {
					break
				}
			}
		}
		if next >= n.nextIndex[from] {
			next = n.nextIndex[from] - 1
		}
		if next <= n.matchIndex[from] {
			next = n.matchIndex[from] + 1
		}
		if next < 1 {
			next = 1
		}
		n.nextIndex[from] = next
		n.sendAppend(from)
	}
	n.checkReads()
}

// --- replicación y commit ----------------------------------------------------

func (n *Node) sendAppend(to string) {
	next := n.nextIndex[to]
	prev := next - 1
	m := Message{Type: MsgAppend, Term: n.term, PrevLogIndex: prev, PrevLogTerm: n.termAt(prev),
		LeaderCommit: n.commitIndex, Seq: n.seq}
	size := 0
	for i := next; i <= n.lastIndex() && len(m.Entries) < n.cfg.MaxAppendEntries; i++ {
		e := n.entries[i-1]
		if len(m.Entries) > 0 && size+len(e.Data) > n.cfg.MaxAppendBytes {
			break
		}
		size += len(e.Data)
		m.Entries = append(m.Entries, e) // copia de la estructura; Data es inmutable
	}
	n.send(to, m)
}

func (n *Node) broadcast() {
	for _, p := range n.peers {
		n.sendAppend(p)
	}
}

// maybeCommit confirma el mayor N replicado en una mayoría Y del mandato actual
// (nunca se confirma por conteo una entrada de un mandato anterior; figura 8).
func (n *Node) maybeCommit() {
	for idx := n.lastIndex(); idx > n.commitIndex; idx-- {
		if n.termAt(idx) != n.term {
			break
		}
		count := 0
		for _, p := range n.cfg.Peers {
			if n.matchIndex[p] >= idx {
				count++
			}
		}
		if count >= n.quorum {
			n.commitIndex = idx
			n.applyCommitted()
			n.broadcast() // difunde el nuevo commit sin esperar al latido
			n.checkReads()
			return
		}
	}
}

func (n *Node) applyCommitted() {
	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		e := n.entries[n.lastApplied-1]
		var res any
		if e.Kind == KindCommand {
			res = n.sm.Apply(e.Index, e.Data)
		}
		if p, ok := n.pending[e.Index]; ok {
			delete(n.pending, e.Index)
			p.timer.Stop()
			if p.term == e.Term {
				p.cb(res, nil)
			} else {
				p.cb(nil, ErrLeadershipLost)
			}
		}
	}
}

// --- escrituras y lecturas ---------------------------------------------------

// Propose añade un comando al log (solo el líder). cb recibe el resultado de
// Apply cuando se confirma, o un error. ErrLeadershipLost y ErrTimeout dejan el
// resultado DESCONOCIDO: el comando aún puede confirmarse.
func (n *Node) Propose(data []byte, cb func(any, error)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	switch {
	case n.stopped:
		cb(nil, ErrStopped)
		return
	case n.halted:
		cb(nil, ErrHalted)
		return
	case n.state != Leader:
		cb(nil, ErrNotLeader)
		return
	case len(data) > n.cfg.MaxCommandBytes:
		cb(nil, ErrTooLarge)
		return
	}
	e := Entry{Index: n.lastIndex() + 1, Term: n.term, Kind: KindCommand, Data: append([]byte(nil), data...)}
	n.entries = append(n.entries, e)
	n.newEntries = append(n.newEntries, e)
	if !n.persist() { // el líder persiste ANTES de contar su copia y de enviar
		cb(nil, ErrHalted)
		return
	}
	n.matchIndex[n.cfg.ID] = e.Index
	p := &proposal{term: n.term, cb: cb}
	idx := e.Index
	p.timer = n.clk.AfterFunc(n.cfg.ProposeTimeout, func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.pending[idx] == p {
			delete(n.pending, idx)
			cb(nil, ErrTimeout)
		}
	})
	n.pending[idx] = p
	n.broadcast()
	n.maybeCommit()
}

// Read ejecuta fn dentro del cerrojo cuando el estado ya incluye todo lo
// confirmado antes de la llamada (ReadIndex, RAFT.md §8).
func (n *Node) Read(fn func(), cb func(error)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	switch {
	case n.stopped:
		cb(ErrStopped)
		return
	case n.halted:
		cb(ErrHalted)
		return
	case n.state != Leader:
		cb(ErrNotLeader)
		return
	case n.noopIndex == 0 || n.commitIndex < n.noopIndex:
		cb(ErrNotReady)
		return
	}
	n.seq++ // fuerza una ronda NUEVA: solo valen acks de mensajes enviados desde ahora
	r := &readReq{readIndex: n.commitIndex, seq: n.seq, fn: fn, cb: cb}
	r.timer = n.clk.AfterFunc(n.cfg.ReadTimeout, func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		for i, x := range n.reads {
			if x == r {
				n.reads = append(n.reads[:i:i], n.reads[i+1:]...)
				cb(ErrTimeout)
				return
			}
		}
	})
	n.reads = append(n.reads, r)
	n.broadcast()
	n.checkReads()
}

func (n *Node) readReady(r *readReq) bool {
	acks := 1
	for _, p := range n.peers {
		if n.ackSeq[p] >= r.seq {
			acks++
		}
	}
	return acks >= n.quorum && n.lastApplied >= r.readIndex
}

func (n *Node) checkReads() {
	if n.state != Leader || len(n.reads) == 0 {
		return
	}
	var rest []*readReq
	var ready []*readReq
	for _, r := range n.reads {
		if n.readReady(r) {
			ready = append(ready, r)
		} else {
			rest = append(rest, r)
		}
	}
	n.reads = rest
	for _, r := range ready {
		r.timer.Stop()
		if r.fn != nil {
			r.fn()
		}
		r.cb(nil)
	}
}

// failPending falla, en orden de índice (determinista), propuestas y lecturas pendientes.
func (n *Node) failPending(err error) {
	idxs := make([]uint64, 0, len(n.pending))
	for i := range n.pending {
		idxs = append(idxs, i)
	}
	sort.Slice(idxs, func(a, b int) bool { return idxs[a] < idxs[b] })
	for _, i := range idxs {
		p := n.pending[i]
		delete(n.pending, i)
		p.timer.Stop()
		p.cb(nil, err)
	}
	rs := n.reads
	n.reads = nil
	rerr := err
	if err == ErrLeadershipLost {
		rerr = ErrNotLeader
	}
	for _, r := range rs {
		r.timer.Stop()
		r.cb(rerr)
	}
}
