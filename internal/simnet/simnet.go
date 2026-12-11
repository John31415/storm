// Package simnet es una red en memoria con fallos inyectables, gobernada por un
// reloj simulable. Sirve para probar la lógica distribuida (Raft, leases,
// detector de fallos) con pérdida, retraso, duplicados, particiones y nodos
// caídos SIN sockets ni esperas reales y de forma reproducible: la misma semilla
// y el mismo guion de test producen la misma historia (Trace).
//
// Modelo de fallos (escenarios del curso):
//   - SetDown(id)            F1/F2: el nodo no envía ni recibe; lo enviado no se encola.
//   - Partition / Block      F5/F6: dos grupos sin comunicación (o un solo sentido).
//   - Heal                   F7: se restablece la comunicación; NO se reentrega nada perdido.
//   - LinkConfig.Loss        F4: pérdida de paquetes con probabilidad p.
//   - LinkConfig.Latency/Jitter  F3: nodo/enlace lento.
//   - LinkConfig.Duplicate   F9: entrega duplicada.
//
// Alcance honesto: simula mensajes opacos entre handlers. No simula HTTP, TCP
// ni reordenaciones que no provengan de la latencia/jitter.
package simnet

import (
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/John31415/storm/internal/clock"
)

// Handler procesa un mensaje entregado. Puede llamar a Send.
type Handler func(from string, msg any)

// LinkConfig describe un enlace dirigido.
type LinkConfig struct {
	Latency   time.Duration // retraso base
	Jitter    time.Duration // retraso extra uniforme en [0, Jitter)
	Loss      float64       // probabilidad de perder cada mensaje, [0,1]
	Duplicate float64       // probabilidad de entregar una segunda copia, [0,1]
}

type link struct{ from, to string }

// Event es una línea de la historia de la red.
type Event struct {
	At     time.Duration // desde la creación de la red
	Kind   string        // sent | delivered | dropped
	From   string
	To     string
	Reason string // solo en dropped
	Msg    any
}

func (e Event) String() string {
	s := fmt.Sprintf("+%v %s %s->%s", e.At, e.Kind, e.From, e.To)
	if e.Reason != "" {
		s += " (" + e.Reason + ")"
	}
	return s
}

// Motivos de descarte.
const (
	ReasonLost         = "lost"
	ReasonPartitioned  = "partitioned"
	ReasonInFlight     = "partitioned_in_flight"
	ReasonSenderDown   = "sender_down"
	ReasonReceiverDown = "receiver_down"
	ReasonNoHandler    = "no_handler"
)

type Network struct {
	clk   clock.Clock
	start time.Time
	def   LinkConfig

	mu       sync.Mutex
	rng      *rand.Rand
	handlers map[string]Handler
	down     map[string]bool
	blocked  map[link]bool
	group    map[string]int
	links    map[link]LinkConfig
	trace    []Event
}

// New crea una red. La semilla fija el azar de pérdida, jitter y duplicados.
func New(clk clock.Clock, seed int64, def LinkConfig) *Network {
	return &Network{
		clk: clk, start: clk.Now(), def: def,
		rng:      rand.New(rand.NewSource(seed)),
		handlers: map[string]Handler{}, down: map[string]bool{},
		blocked: map[link]bool{}, group: map[string]int{}, links: map[link]LinkConfig{},
	}
}

// Register asocia el handler de un nodo.
func (n *Network) Register(id string, h Handler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[id] = h
}

// SetLink sobrescribe la configuración del enlace dirigido from->to.
func (n *Network) SetLink(from, to string, cfg LinkConfig) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.links[link{from, to}] = cfg
}

// SetDown marca un nodo caído (true) o recuperado (false).
func (n *Network) SetDown(id string, down bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.down[id] = down
}

// Partition divide la red: los nodos de grupos distintos no se comunican, en
// ningún sentido. Los nodos que no aparezcan forman otro grupo (entre sí sí se hablan).
func (n *Network) Partition(groups ...[]string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.group = map[string]int{}
	for i, g := range groups {
		for _, id := range g {
			n.group[id] = i + 1
		}
	}
}

// Block corta solo el sentido from->to (partición asimétrica).
func (n *Network) Block(from, to string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked[link{from, to}] = true
}

// Heal elimina particiones y bloqueos. No revive nodos caídos ni reentrega
// mensajes descartados: reconciliar después es responsabilidad del protocolo.
func (n *Network) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.group = map[string]int{}
	n.blocked = map[link]bool{}
}

func (n *Network) reachable(from, to string) bool {
	return !n.blocked[link{from, to}] && n.group[from] == n.group[to]
}

func (n *Network) record(kind, from, to, reason string, msg any) {
	n.trace = append(n.trace, Event{
		At: n.clk.Now().Sub(n.start), Kind: kind, From: from, To: to, Reason: reason, Msg: msg,
	})
}

// Send envía msg de from a to. No bloquea y no informa del resultado: igual que
// una red real, el emisor solo puede enterarse por una respuesta o un timeout.
func (n *Network) Send(from, to string, msg any) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.record("sent", from, to, "", msg)
	switch {
	case n.down[from]:
		n.record("dropped", from, to, ReasonSenderDown, msg)
		return
	case !n.reachable(from, to):
		n.record("dropped", from, to, ReasonPartitioned, msg)
		return
	}
	cfg, ok := n.links[link{from, to}]
	if !ok {
		cfg = n.def
	}
	if cfg.Loss > 0 && n.rng.Float64() < cfg.Loss {
		n.record("dropped", from, to, ReasonLost, msg)
		return
	}
	copies := 1
	if cfg.Duplicate > 0 && n.rng.Float64() < cfg.Duplicate {
		copies = 2
	}
	for i := 0; i < copies; i++ {
		d := cfg.Latency
		if cfg.Jitter > 0 {
			d += time.Duration(n.rng.Int63n(int64(cfg.Jitter)))
		}
		n.clk.AfterFunc(d, func() { n.deliver(from, to, msg) })
	}
}

func (n *Network) deliver(from, to string, msg any) {
	n.mu.Lock()
	switch {
	case n.down[to]:
		n.record("dropped", from, to, ReasonReceiverDown, msg)
		n.mu.Unlock()
		return
	case !n.reachable(from, to):
		n.record("dropped", from, to, ReasonInFlight, msg)
		n.mu.Unlock()
		return
	}
	h := n.handlers[to]
	if h == nil {
		n.record("dropped", from, to, ReasonNoHandler, msg)
		n.mu.Unlock()
		return
	}
	n.record("delivered", from, to, "", msg)
	n.mu.Unlock()
	h(from, msg) // sin el cerrojo: el handler puede responder con Send
}

// Trace devuelve una copia de la historia de eventos.
func (n *Network) Trace() []Event {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]Event(nil), n.trace...)
}

// Count cuenta eventos de un tipo; reason == "" acepta cualquier motivo.
func (n *Network) Count(kind, reason string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	c := 0
	for _, e := range n.trace {
		if e.Kind == kind && (reason == "" || e.Reason == reason) {
			c++
		}
	}
	return c
}
