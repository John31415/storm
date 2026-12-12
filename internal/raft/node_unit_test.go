package raft

import (
	"errors"
	"io"
	"log/slog"
	"math/rand"
	"testing"
	"time"

	"github.com/John31415/storm/internal/clock"
)

var unitPeers = []string{"n1", "n2", "n3", "n4", "n5"}

type sent struct {
	to string
	m  Message
}

type stubTransport struct {
	sent   []sent
	onSend func(to string, m Message)
}

func (s *stubTransport) Send(to string, m Message) {
	if s.onSend != nil {
		s.onSend(to, m)
	}
	s.sent = append(s.sent, sent{to, m})
}

func (s *stubTransport) take() []sent { out := s.sent; s.sent = nil; return out }

type nopSM struct{ applied []string }

func (s *nopSM) Apply(i uint64, d []byte) any { s.applied = append(s.applied, string(d)); return nil }

type unit struct {
	n   *Node
	clk *clock.Manual
	tr  *stubTransport
	st  *MemStorage
	sm  *nopSM
}

func newUnit(t *testing.T, st *MemStorage) *unit {
	t.Helper()
	clk := clock.NewManual(time.Unix(0, 0))
	tr := &stubTransport{}
	sm := &nopSM{}
	cfg := DefaultConfig("n1", unitPeers, rand.New(rand.NewSource(1)))
	n, err := New(cfg, st, tr, sm, clk, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	n.Start()
	return &unit{n, clk, tr, st, sm}
}

// elect lleva a n1 a líder: vence el timeout, pide votos y recibe dos concesiones.
func (u *unit) elect(t *testing.T) {
	t.Helper()
	u.clk.Advance(u.n.cfg.ElectionMax)
	in := u.n.Inspect()
	if in.State != Candidate {
		t.Fatalf("esperaba candidato tras el timeout, es %v", in.State)
	}
	u.n.Step("n2", Message{Type: MsgVoteResp, Term: in.Term, VoteGranted: true})
	u.n.Step("n3", Message{Type: MsgVoteResp, Term: in.Term, VoteGranted: true})
	if u.n.Inspect().State != Leader {
		t.Fatal("no llegó a líder con 3 votos")
	}
	u.tr.take()
}

func cmd(i, term uint64, s string) Entry {
	return Entry{Index: i, Term: term, Kind: KindCommand, Data: []byte(s)}
}

// Un AppendEntries duplicado o viejo cuyas entradas ya coinciden NO trunca (RAFT.md §7.3).
func TestDuplicateAppendDoesNotTruncate(t *testing.T) {
	u := newUnit(t, NewMemStorage())
	u.n.Step("n2", Message{Type: MsgAppend, Term: 1, Entries: []Entry{cmd(1, 1, "a"), cmd(2, 1, "b"), cmd(3, 1, "c")}})
	if got := len(u.n.Inspect().Log); got != 3 {
		t.Fatalf("log=%d, quería 3", got)
	}
	// Mensaje viejo/duplicado con solo la primera entrada.
	u.n.Step("n2", Message{Type: MsgAppend, Term: 1, Entries: []Entry{cmd(1, 1, "a")}})
	if got := len(u.n.Inspect().Log); got != 3 {
		t.Fatalf("un duplicado truncó el log: %d entradas", got)
	}
	if _, es := u.st.Snapshot(); len(es) != 3 {
		t.Fatalf("lo durable perdió entradas: %d", len(es))
	}
}

// Un conflicto real (mismo índice, otro mandato) sí trunca y reemplaza.
func TestConflictingAppendTruncatesAndReplaces(t *testing.T) {
	u := newUnit(t, NewMemStorage())
	u.n.Step("n2", Message{Type: MsgAppend, Term: 1, Entries: []Entry{cmd(1, 1, "a"), cmd(2, 1, "b"), cmd(3, 1, "c")}})
	u.n.Step("n3", Message{Type: MsgAppend, Term: 2, PrevLogIndex: 1, PrevLogTerm: 1, Entries: []Entry{cmd(2, 2, "B")}})
	in := u.n.Inspect()
	if len(in.Log) != 2 || string(in.Log[1].Data) != "B" || in.Log[1].Term != 2 {
		t.Fatalf("log tras conflicto: %+v", in.Log)
	}
	if _, es := u.st.Snapshot(); len(es) != 2 || string(es[1].Data) != "B" {
		t.Fatalf("lo durable no refleja el truncado: %+v", es)
	}
}

// commitIndex = min(LeaderCommit, última entrada NUEVA de este mensaje), no len(log).
func TestCommitIndexUsesLastNewEntry(t *testing.T) {
	u := newUnit(t, NewMemStorage())
	u.n.Step("n2", Message{Type: MsgAppend, Term: 1, Entries: []Entry{cmd(1, 1, "a"), cmd(2, 1, "b"), cmd(3, 1, "c")}})
	// Latido con prev=1 y LeaderCommit=3: solo se sabe que el índice 1 coincide con el líder.
	u.n.Step("n2", Message{Type: MsgAppend, Term: 1, PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 3})
	if got := u.n.Inspect().CommitIndex; got != 1 {
		t.Fatalf("commitIndex=%d, debía ser 1 (min(3, prev+len=1))", got)
	}
}

// Figura 8 del artículo: una entrada de un mandato anterior no se confirma por conteo.
func TestOnlyCurrentTermEntriesCommittedByCount(t *testing.T) {
	st := NewMemStorage()
	if err := st.Save(&HardState{Term: 2}, 0, []Entry{cmd(1, 2, "viejo")}); err != nil {
		t.Fatal(err)
	}
	u := newUnit(t, st)
	u.elect(t) // mandato 3: log = [viejo(t2), no-op(t3)]
	in := u.n.Inspect()
	if len(in.Log) != 2 || in.Log[1].Term != 3 || in.Log[1].Kind != KindNoop {
		t.Fatalf("el líder debía añadir un no-op de su mandato: %+v", in.Log)
	}
	// Dos pares confirman solo hasta el índice 1 (entrada del mandato 2): con el
	// propio líder son 3 de 5, pero NO se debe confirmar por conteo.
	u.n.Step("n2", Message{Type: MsgAppendResp, Term: 3, Success: true, MatchIndex: 1, Seq: 99})
	u.n.Step("n3", Message{Type: MsgAppendResp, Term: 3, Success: true, MatchIndex: 1, Seq: 99})
	if got := u.n.Inspect().CommitIndex; got != 0 {
		t.Fatalf("confirmó por conteo una entrada de un mandato anterior: commit=%d", got)
	}
	// Al replicar el no-op (mandato 3) se confirman ambas.
	u.n.Step("n2", Message{Type: MsgAppendResp, Term: 3, Success: true, MatchIndex: 2, Seq: 99})
	u.n.Step("n3", Message{Type: MsgAppendResp, Term: 3, Success: true, MatchIndex: 2, Seq: 99})
	if got := u.n.Inspect().CommitIndex; got != 2 {
		t.Fatalf("commit=%d, esperaba 2 tras replicar el no-op", got)
	}
	if len(u.sm.applied) != 1 || u.sm.applied[0] != "viejo" {
		t.Fatalf("aplicado: %v (el no-op no se aplica a la máquina de estados)", u.sm.applied)
	}
}

func commitNoop(u *unit) {
	noop := u.n.Inspect().NoopIndex
	u.n.Step("n2", Message{Type: MsgAppendResp, Term: u.n.Inspect().Term, Success: true, MatchIndex: noop, Seq: 1})
	u.n.Step("n3", Message{Type: MsgAppendResp, Term: u.n.Inspect().Term, Success: true, MatchIndex: noop, Seq: 1})
}

// Antes de confirmar el no-op de su mandato, el líder no sirve lecturas.
func TestReadBeforeNoopCommittedIsNotReady(t *testing.T) {
	u := newUnit(t, NewMemStorage())
	u.elect(t)
	var got error
	u.n.Read(func() { t.Fatal("fn no debía ejecutarse") }, func(err error) { got = err })
	if !errors.Is(got, ErrNotReady) {
		t.Fatalf("err=%v, esperaba ErrNotReady", got)
	}
}

// Un ack de un latido ANTERIOR a la lectura no confirma el liderazgo (RAFT.md §8).
func TestReadIndexRejectsStaleHeartbeatAck(t *testing.T) {
	u := newUnit(t, NewMemStorage())
	u.elect(t)
	commitNoop(u)
	u.tr.take()

	ran, done := false, false
	var rerr error
	u.n.Read(func() { ran = true }, func(err error) { done, rerr = true, err })
	var seq uint64
	for _, s := range u.tr.sent {
		if s.m.Type == MsgAppend && s.m.Seq > seq {
			seq = s.m.Seq
		}
	}
	if seq < 2 {
		t.Fatalf("la lectura debía forzar una ronda con Seq nuevo, Seq=%d", seq)
	}
	term := u.n.Inspect().Term
	// Acks de la ronda anterior (seq-1): no valen.
	u.n.Step("n2", Message{Type: MsgAppendResp, Term: term, Success: true, MatchIndex: 1, Seq: seq - 1})
	u.n.Step("n3", Message{Type: MsgAppendResp, Term: term, Success: true, MatchIndex: 1, Seq: seq - 1})
	if done || ran {
		t.Fatal("la lectura se completó con acks de un latido anterior a ella")
	}
	// Acks de la ronda de la lectura: valen (líder + 2 = mayoría).
	u.n.Step("n2", Message{Type: MsgAppendResp, Term: term, Success: true, MatchIndex: 1, Seq: seq})
	u.n.Step("n3", Message{Type: MsgAppendResp, Term: term, Success: true, MatchIndex: 1, Seq: seq})
	if !done || !ran || rerr != nil {
		t.Fatalf("la lectura debía completarse: done=%v ran=%v err=%v", done, ran, rerr)
	}
}

// El voto sobrevive a un reinicio: no se vota a dos candidatos en el mismo mandato (R1).
// El mandato 5 se adopta ANTES (por un latido de n4), de modo que el voto a n2 es el
// único cambio pendiente y no puede "colarse" en el Save de un cambio de mandato.
func TestVoteSurvivesRestart(t *testing.T) {
	st := NewMemStorage()
	u := newUnit(t, st)
	u.n.Step("n4", Message{Type: MsgAppend, Term: 5})
	u.tr.take()
	u.n.Step("n2", Message{Type: MsgVote, Term: 5})
	if r := u.tr.take(); len(r) != 1 || !r[0].m.VoteGranted {
		t.Fatalf("debía conceder el voto: %+v", r)
	}
	u2 := newUnit(t, st) // "reinicio": mismo almacenamiento
	if in := u2.n.Inspect(); in.Term != 5 || in.VotedFor != "n2" {
		t.Fatalf("estado recuperado: term=%d votedFor=%q", in.Term, in.VotedFor)
	}
	u2.n.Step("n3", Message{Type: MsgVote, Term: 5})
	if r := u2.tr.take(); len(r) != 1 || r[0].m.VoteGranted {
		t.Fatalf("votó dos veces en el mandato 5: %+v", r)
	}
}

// El líder no cuenta ni aplica una entrada cuyo Save falló. Con un clúster de un
// solo miembro (quórum 1) la copia propia decide el commit: distingue "persistir y
// luego contar" de "contar y luego persistir".
func TestLeaderDoesNotCountUnpersistedEntry(t *testing.T) {
	st := NewMemStorage()
	clk := clock.NewManual(time.Unix(0, 0))
	sm := &nopSM{}
	cfg := DefaultConfig("n1", []string{"n1"}, rand.New(rand.NewSource(1)))
	n, err := New(cfg, st, &stubTransport{}, sm, clk, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	n.Start()
	clk.Advance(cfg.ElectionMax)
	if in := n.Inspect(); in.State != Leader || in.CommitIndex != in.NoopIndex {
		t.Fatalf("un nodo único debía ser líder con su no-op confirmado: %+v", in)
	}
	st.FailNextSave(errors.New("disco lleno"))
	var got error
	n.Propose([]byte("perdido"), func(_ any, err error) { got = err })
	if len(sm.applied) != 0 {
		t.Fatalf("se aplicó un comando que no llegó a disco: %v", sm.applied)
	}
	if !errors.Is(got, ErrHalted) || !n.Inspect().Halted {
		t.Fatalf("err=%v halted=%v, esperaba ErrHalted y nodo detenido", got, n.Inspect().Halted)
	}
	if _, es := st.Snapshot(); len(es) != 1 { // solo el no-op
		t.Fatalf("lo durable: %d entradas", len(es))
	}
}

// Lo que un mensaje afirma ya es durable cuando sale (persistir antes de responder).
func TestPersistBeforeRespondUnit(t *testing.T) {
	st := NewMemStorage()
	u := newUnit(t, st)
	u.tr.onSend = func(to string, m Message) {
		hs, log := st.Snapshot()
		switch m.Type {
		case MsgVoteResp:
			if m.VoteGranted && (hs.VotedFor != to || hs.Term != m.Term) {
				t.Errorf("voto enviado sin persistir: %+v", hs)
			}
		case MsgAppendResp:
			if m.Success && uint64(len(log)) < m.MatchIndex {
				t.Errorf("match=%d enviado con %d entradas durables", m.MatchIndex, len(log))
			}
		}
	}
	u.n.Step("n2", Message{Type: MsgVote, Term: 3})
	u.n.Step("n3", Message{Type: MsgAppend, Term: 4, Entries: []Entry{cmd(1, 4, "x"), cmd(2, 4, "y")}})
	if len(u.tr.sent) != 2 {
		t.Fatalf("mensajes enviados: %d", len(u.tr.sent))
	}
}

// Un fallo de disco detiene la réplica: no responde ni envía nada más.
func TestStorageFailureHaltsNode(t *testing.T) {
	st := NewMemStorage()
	u := newUnit(t, st)
	halted := error(nil)
	u.n.cfg.OnHalt = func(err error) { halted = err }
	st.FailNextSave(errors.New("disco lleno"))
	u.n.Step("n2", Message{Type: MsgVote, Term: 2})
	if len(u.tr.sent) != 0 {
		t.Fatalf("respondió pese al fallo de disco: %+v", u.tr.sent)
	}
	if !u.n.Inspect().Halted || halted == nil {
		t.Fatal("el nodo debía quedar detenido y avisar a OnHalt")
	}
	u.n.Step("n3", Message{Type: MsgVote, Term: 3})
	u.clk.Advance(5 * time.Second)
	if len(u.tr.sent) != 0 {
		t.Fatal("un nodo detenido siguió enviando")
	}
}

// Una propuesta pendiente falla con ErrLeadershipLost si el líder abdica.
func TestProposeFailsWhenLeadershipLost(t *testing.T) {
	u := newUnit(t, NewMemStorage())
	u.elect(t)
	var got error
	u.n.Propose([]byte("x"), func(_ any, err error) { got = err })
	u.n.Step("n4", Message{Type: MsgAppend, Term: u.n.Inspect().Term + 1})
	if !errors.Is(got, ErrLeadershipLost) {
		t.Fatalf("err=%v, esperaba ErrLeadershipLost", got)
	}
	// Un comando demasiado grande se rechaza sin tocar el log.
	var tooBig error
	u2 := newUnit(t, NewMemStorage())
	u2.elect(t)
	u2.n.Propose(make([]byte, u2.n.cfg.MaxCommandBytes+1), func(_ any, err error) { tooBig = err })
	if !errors.Is(tooBig, ErrTooLarge) {
		t.Fatalf("err=%v, esperaba ErrTooLarge", tooBig)
	}
}
