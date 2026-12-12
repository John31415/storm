// Package raft es un núcleo Raft propio, dirigido por eventos (docs/RAFT.md).
//
// No crea goroutines ni llama a time.Now: todo el tiempo pasa por clock.Clock y
// todos los eventos (mensajes, temporizadores, propuestas, lecturas) se
// serializan con un único cerrojo. Con clock.Manual + simnet, un test de un solo
// hilo produce siempre la misma historia.
package raft

import (
	"errors"
	"fmt"
	"math/rand"
	"time"
)

// Errores que ve quien propone o lee. ErrLeadershipLost y ErrTimeout significan
// RESULTADO DESCONOCIDO: la entrada pudo confirmarse bajo otro líder (RAFT.md §11).
var (
	ErrNotLeader      = errors.New("raft: not leader")
	ErrLeadershipLost = errors.New("raft: leadership lost, outcome unknown")
	ErrTimeout        = errors.New("raft: timeout, outcome unknown")
	ErrNotReady       = errors.New("raft: leader has not committed an entry of its term yet")
	ErrStopped        = errors.New("raft: node stopped")
	ErrHalted         = errors.New("raft: node halted after a storage failure")
	ErrTooLarge       = errors.New("raft: command too large")
)

// Kind distingue el no-op que añade un líder al empezar su mandato de un comando.
type Kind uint8

const (
	KindNoop    Kind = 0
	KindCommand Kind = 1
)

// Entry es una entrada del log. Data se trata como inmutable.
type Entry struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
	Kind  Kind   `json:"kind"`
	Data  []byte `json:"data,omitempty"`
}

// HardState es lo que debe sobrevivir a un reinicio además del log.
type HardState struct {
	Term     uint64 `json:"term"`
	VotedFor string `json:"voted_for"`
}

type MsgType string

const (
	MsgVote       MsgType = "vote"
	MsgVoteResp   MsgType = "vote_resp"
	MsgAppend     MsgType = "append"
	MsgAppendResp MsgType = "append_resp"
)

// Message es el único tipo de mensaje; cada Type usa un subconjunto de campos.
// El emisor lo identifica el transporte (parámetro from de Node.Step).
type Message struct {
	Type MsgType `json:"type"`
	Term uint64  `json:"term"`

	// vote
	LastLogIndex uint64 `json:"last_log_index,omitempty"`
	LastLogTerm  uint64 `json:"last_log_term,omitempty"`
	// vote_resp
	VoteGranted bool `json:"vote_granted,omitempty"`

	// append
	PrevLogIndex uint64  `json:"prev_log_index,omitempty"`
	PrevLogTerm  uint64  `json:"prev_log_term,omitempty"`
	Entries      []Entry `json:"entries,omitempty"`
	LeaderCommit uint64  `json:"leader_commit,omitempty"`
	// Seq identifica la ronda de latidos (ReadIndex); la respuesta lo repite.
	Seq uint64 `json:"seq,omitempty"`

	// append_resp
	Success       bool   `json:"success,omitempty"`
	MatchIndex    uint64 `json:"match_index,omitempty"`
	ConflictIndex uint64 `json:"conflict_index,omitempty"`
	ConflictTerm  uint64 `json:"conflict_term,omitempty"`
}

// Storage persiste el estado duro y el log. Save debe ser DURABLE al volver
// (fsync): el núcleo responde a otros nodos solo después de que Save vuelva.
type Storage interface {
	Load() (HardState, []Entry, error)
	// Save aplica, en orden: truncado (si truncateFrom > 0 se descartan las
	// entradas con índice >= truncateFrom), entradas nuevas y estado duro (si hs != nil).
	Save(hs *HardState, truncateFrom uint64, entries []Entry) error
	Close() error
}

// Transport envía sin bloquear y sin garantías (puede perder, duplicar, reordenar).
type Transport interface {
	Send(to string, m Message)
}

// StateMachine debe ser determinista: Apply solo puede usar el comando y su estado.
type StateMachine interface {
	Apply(index uint64, data []byte) any
}

// Config de una réplica. Todos los tiempos son configurables (RAFT.md §6).
type Config struct {
	ID    string
	Peers []string // todos los miembros, incluido ID

	HeartbeatInterval time.Duration
	ElectionMin       time.Duration
	ElectionMax       time.Duration
	ProposeTimeout    time.Duration
	ReadTimeout       time.Duration

	MaxAppendEntries int
	MaxAppendBytes   int
	MaxCommandBytes  int

	CheckQuorum bool
	Rand        *rand.Rand // inyectado: sin math/rand global
	OnHalt      func(error)
}

// DefaultConfig devuelve los valores provisionales de RAFT.md §6.
func DefaultConfig(id string, peers []string, rnd *rand.Rand) Config {
	return Config{
		ID: id, Peers: peers,
		HeartbeatInterval: 100 * time.Millisecond,
		ElectionMin:       500 * time.Millisecond,
		ElectionMax:       1000 * time.Millisecond,
		ProposeTimeout:    2 * time.Second,
		ReadTimeout:       2 * time.Second,
		MaxAppendEntries:  64,
		MaxAppendBytes:    256 << 10,
		MaxCommandBytes:   64 << 10,
		CheckQuorum:       true,
		Rand:              rnd,
	}
}

func (c Config) validate() error {
	found := false
	seen := map[string]bool{}
	for _, p := range c.Peers {
		if seen[p] {
			return fmt.Errorf("raft: miembro repetido %q", p)
		}
		seen[p] = true
		found = found || p == c.ID
	}
	switch {
	case !found:
		return fmt.Errorf("raft: %q no está en Peers", c.ID)
	case c.HeartbeatInterval <= 0, c.ElectionMin <= c.HeartbeatInterval, c.ElectionMax <= c.ElectionMin:
		return errors.New("raft: se exige 0 < HeartbeatInterval < ElectionMin < ElectionMax")
	case c.ProposeTimeout <= 0, c.ReadTimeout <= 0:
		return errors.New("raft: ProposeTimeout y ReadTimeout deben ser > 0")
	case c.MaxAppendEntries <= 0, c.MaxAppendBytes <= 0, c.MaxCommandBytes <= 0:
		return errors.New("raft: límites de tamaño deben ser > 0")
	case c.Rand == nil:
		return errors.New("raft: Config.Rand es obligatorio (aleatoriedad inyectada)")
	}
	return nil
}
