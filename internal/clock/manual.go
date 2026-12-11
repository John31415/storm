package clock

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

// maxFiresPerAdvance corta tormentas de temporizadores (un callback que se
// re-arma con d=0 para siempre) en vez de colgar el test.
const maxFiresPerAdvance = 100_000

// Manual es un reloj controlado por el test.
type Manual struct {
	mu     sync.Mutex
	now    time.Time
	seq    uint64
	timers []*manualTimer // ordenados por (when, seq)
}

type manualTimer struct {
	m    *Manual
	when time.Time
	seq  uint64
	f    func()
	done bool // disparado o detenido
}

// NewManual crea un reloj que arranca en `start`.
func NewManual(start time.Time) *Manual { return &Manual{now: start} }

func (m *Manual) Now() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.now
}

func (m *Manual) Since(t time.Time) time.Duration { return m.Now().Sub(t) }

func (m *Manual) AfterFunc(d time.Duration, f func()) Timer {
	m.mu.Lock()
	defer m.mu.Unlock()
	if d < 0 {
		d = 0
	}
	m.seq++
	t := &manualTimer{m: m, when: m.now.Add(d), seq: m.seq, f: f}
	i := sort.Search(len(m.timers), func(i int) bool {
		a := m.timers[i]
		return a.when.After(t.when) || (a.when.Equal(t.when) && a.seq > t.seq)
	})
	m.timers = append(m.timers, nil)
	copy(m.timers[i+1:], m.timers[i:])
	m.timers[i] = t
	return t
}

func (m *Manual) After(d time.Duration) <-chan time.Time {
	ch := make(chan time.Time, 1)
	m.AfterFunc(d, func() { ch <- m.Now() })
	return ch
}

func (t *manualTimer) Stop() bool {
	m := t.m
	m.mu.Lock()
	defer m.mu.Unlock()
	if t.done {
		return false
	}
	t.done = true
	for i, x := range m.timers {
		if x == t {
			m.timers = append(m.timers[:i], m.timers[i+1:]...)
			break
		}
	}
	return true
}

// Advance mueve el tiempo d hacia delante ejecutando, en orden, todos los
// temporizadores que venzan en el intervalo (incluidos los que los propios
// callbacks programen dentro del intervalo). Dentro de cada callback, Now()
// vale exactamente el instante de vencimiento.
func (m *Manual) Advance(d time.Duration) {
	m.mu.Lock()
	target := m.now.Add(d)
	m.mu.Unlock()
	for fired := 0; ; fired++ {
		if fired > maxFiresPerAdvance {
			panic(fmt.Sprintf("clock: más de %d temporizadores en un Advance: ¿tormenta de re-armado?", maxFiresPerAdvance))
		}
		m.mu.Lock()
		if len(m.timers) == 0 || m.timers[0].when.After(target) {
			m.now = target
			m.mu.Unlock()
			return
		}
		t := m.timers[0]
		m.timers = m.timers[1:]
		t.done = true
		if t.when.After(m.now) {
			m.now = t.when
		}
		m.mu.Unlock()
		t.f() // sin el cerrojo: el callback puede usar el reloj
	}
}

// AdvanceToNext salta al siguiente vencimiento y lo ejecuta. Devuelve false si
// no hay temporizadores pendientes.
func (m *Manual) AdvanceToNext() bool {
	m.mu.Lock()
	if len(m.timers) == 0 {
		m.mu.Unlock()
		return false
	}
	d := m.timers[0].when.Sub(m.now)
	m.mu.Unlock()
	m.Advance(d)
	return true
}

// Pending es el número de temporizadores sin disparar ni detener.
func (m *Manual) Pending() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.timers)
}
