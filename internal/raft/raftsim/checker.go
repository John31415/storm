package raftsim

import (
	"bytes"
	"fmt"

	"github.com/John31415/storm/internal/raft"
)

// Checker acumula historia entre pasos para comprobar los cinco invariantes de
// Raft (RAFT.md §15.1) y la regla «persistir antes de responder» (§15.2).
type Checker struct {
	leaders    map[uint64]string       // R1: mandato -> líder
	leaderLog  map[string][]raft.Entry // R2: log del líder en su mandato actual
	leaderTerm map[string]uint64
	committed  map[uint64]raft.Entry // R4/R5: índice -> entrada confirmada
	commitTerm map[uint64]uint64     // mandato visible cuando se observó el commit
	applied    map[uint64][]byte     // R5: índice -> comando aplicado
	nodeTerm   map[string]uint64     // el mandato de una réplica nunca baja
}

func newChecker() *Checker {
	return &Checker{
		leaders: map[uint64]string{}, leaderLog: map[string][]raft.Entry{},
		leaderTerm: map[string]uint64{}, committed: map[uint64]raft.Entry{},
		commitTerm: map[uint64]uint64{}, applied: map[uint64][]byte{},
		nodeTerm: map[string]uint64{},
	}
}

func same(a, b raft.Entry) bool {
	return a.Index == b.Index && a.Term == b.Term && a.Kind == b.Kind && bytes.Equal(a.Data, b.Data)
}

// violationInNode informa una violación detectada DENTRO de un evento de un nodo
// (con su cerrojo tomado): no puede llamar a Inspect, así que vuelca el
// almacenamiento durable y la traza de la red en su lugar.
func (c *Cluster) violationInNode(inv, format string, a ...any) {
	c.T.Helper()
	var b bytes.Buffer
	for _, id := range c.IDs {
		hs, log := c.Stores[id].Snapshot()
		fmt.Fprintf(&b, "  %s durable: term=%d votedFor=%q log=%d\n", id, hs.Term, hs.VotedFor, len(log))
	}
	c.T.Fatalf("[seed %d, t=%v] INVARIANTE %s VIOLADO: %s\n%s%s", c.Seed, c.Clk.Now().Format("15:04:05.000"),
		inv, fmt.Sprintf(format, a...), b.String(), c.traceTail())
}

func (c *Cluster) violation(inv, format string, a ...any) {
	c.T.Helper()
	c.T.Fatalf("[seed %d, t=%v] INVARIANTE %s VIOLADO: %s\n%s", c.Seed, c.Clk.Now().Format("15:04:05.000"), inv, fmt.Sprintf(format, a...), c.dump())
}

// Check comprueba todos los invariantes sobre las réplicas vivas.
func (c *Cluster) Check() {
	c.T.Helper()
	ck := c.chk
	var ins []raft.Inspection
	for _, id := range c.Live() {
		ins = append(ins, c.Nodes[id].Inspect())
	}
	for _, in := range ins {
		// Sanidad por réplica.
		if in.Term < ck.nodeTerm[in.ID] {
			c.violation("monotonía", "%s bajó de mandato %d a %d", in.ID, ck.nodeTerm[in.ID], in.Term)
		}
		ck.nodeTerm[in.ID] = in.Term
		if in.CommitIndex > uint64(len(in.Log)) || in.LastApplied > in.CommitIndex {
			c.violation("sanidad", "%s commit=%d applied=%d len(log)=%d", in.ID, in.CommitIndex, in.LastApplied, len(in.Log))
		}
		var prevTerm uint64
		for i, e := range in.Log {
			if e.Index != uint64(i+1) || e.Term < prevTerm || e.Term > in.Term {
				c.violation("sanidad", "%s log mal formado en %d: %+v (term nodo %d)", in.ID, i+1, e, in.Term)
			}
			prevTerm = e.Term
		}

		// R1 Election Safety.
		if in.State == raft.Leader {
			if prev, ok := ck.leaders[in.Term]; ok && prev != in.ID {
				c.violation("R1 Election Safety", "mandato %d con dos líderes: %s y %s", in.Term, prev, in.ID)
			}
			ck.leaders[in.Term] = in.ID
		}

		// R2 Leader Append-Only (mientras siga siendo líder del mismo mandato).
		if in.State == raft.Leader && ck.leaderTerm[in.ID] == in.Term {
			old := ck.leaderLog[in.ID]
			if len(in.Log) < len(old) {
				c.violation("R2 Leader Append-Only", "%s (mandato %d) encogió su log de %d a %d", in.ID, in.Term, len(old), len(in.Log))
			}
			for i := range old {
				if !same(old[i], in.Log[i]) {
					c.violation("R2 Leader Append-Only", "%s (mandato %d) modificó la entrada %d", in.ID, in.Term, i+1)
				}
			}
		}
		if in.State == raft.Leader {
			ck.leaderTerm[in.ID], ck.leaderLog[in.ID] = in.Term, in.Log
		} else {
			delete(ck.leaderTerm, in.ID)
			delete(ck.leaderLog, in.ID)
		}
	}

	// R3 Log Matching: misma (índice, mandato) => mismo prefijo.
	for i := 0; i < len(ins); i++ {
		for j := i + 1; j < len(ins); j++ {
			a, b := ins[i], ins[j]
			top := -1
			for k := 0; k < len(a.Log) && k < len(b.Log); k++ {
				if a.Log[k].Term == b.Log[k].Term {
					top = k
				}
			}
			for k := 0; k <= top; k++ {
				if !same(a.Log[k], b.Log[k]) {
					c.violation("R3 Log Matching", "%s y %s coinciden en (índice %d, mandato %d) pero difieren en %d",
						a.ID, b.ID, top+1, a.Log[top].Term, k+1)
				}
			}
		}
	}

	// Entradas confirmadas: una vez confirmada, nunca cambia (R5 por log).
	// commitTerm[i] = mayor mandato entre las réplicas que ven confirmado i en el
	// primer paso en que se observa: cota superior del mandato real del commit,
	// así que R4 solo exige lo que de verdad debe cumplirse.
	obsTerm := map[uint64]uint64{}
	for _, in := range ins {
		for i := uint64(1); i <= in.CommitIndex; i++ {
			e := in.Log[i-1]
			if old, ok := ck.committed[i]; ok {
				if !same(old, e) {
					c.violation("R5 State Machine Safety", "índice %d confirmado como %+v y ahora %+v en %s", i, old, e, in.ID)
				}
			} else {
				ck.committed[i] = e
			}
			if _, known := ck.commitTerm[i]; !known && in.Term > obsTerm[i] {
				obsTerm[i] = in.Term // commitTerm aún no fijado: primer paso en que se observa
			}
		}
	}
	for i, t := range obsTerm {
		ck.commitTerm[i] = t
	}

	// R4 Leader Completeness: todo líder de mandato mayor que el de un commit lo contiene.
	for _, in := range ins {
		if in.State != raft.Leader {
			continue
		}
		for _, idx := range sortedKeys(ck.committed) {
			if ck.commitTerm[idx] < in.Term {
				if uint64(len(in.Log)) < idx || !same(in.Log[idx-1], ck.committed[idx]) {
					c.violation("R4 Leader Completeness", "líder %s (mandato %d) no contiene la entrada %d confirmada en mandato <= %d",
						in.ID, in.Term, idx, ck.commitTerm[idx])
				}
			}
		}
	}
}

// onApply: R5, nadie aplica un comando distinto en el mismo índice.
func (ck *Checker) onApply(c *Cluster, id string, index uint64, data []byte) {
	if old, ok := ck.applied[index]; ok && !bytes.Equal(old, data) {
		c.violationInNode("R5 State Machine Safety", "%s aplicó %q en el índice %d, otra réplica aplicó %q", id, data, index, old)
	}
	ck.applied[index] = append([]byte(nil), data...)
}

// checkSend comprueba «persistir antes de responder» en el instante del envío:
// lo que un mensaje afirma debe estar ya en el almacenamiento durable del emisor.
func (c *Cluster) checkSend(from, to string, m raft.Message) {
	c.T.Helper()
	hs, log := c.Stores[from].Snapshot()
	if m.Term > hs.Term {
		c.violationInNode("persistir-antes", "%s envía %s con mandato %d pero lo durable es %d", from, m.Type, m.Term, hs.Term)
	}
	switch m.Type {
	case raft.MsgVote:
		if hs.VotedFor != from || hs.Term != m.Term {
			c.violationInNode("persistir-antes", "%s pide voto en mandato %d sin haber persistido su propio voto (%+v)", from, m.Term, hs)
		}
	case raft.MsgVoteResp:
		if m.VoteGranted && (hs.VotedFor != to || hs.Term != m.Term) {
			c.violationInNode("persistir-antes", "%s concede voto a %s en mandato %d sin persistirlo (%+v)", from, to, m.Term, hs)
		}
	case raft.MsgAppendResp:
		if m.Success && uint64(len(log)) < m.MatchIndex {
			c.violationInNode("persistir-antes", "%s confirma match=%d pero solo tiene %d entradas durables", from, m.MatchIndex, len(log))
		}
	case raft.MsgAppend:
		if need := m.PrevLogIndex + uint64(len(m.Entries)); uint64(len(log)) < need {
			c.violationInNode("persistir-antes", "%s envía hasta el índice %d pero solo tiene %d durables", from, need, len(log))
		}
	}
}
