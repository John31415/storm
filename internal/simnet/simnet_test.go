package simnet

import (
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/John31415/storm/internal/clock"
)

var t0 = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

type rig struct {
	clk *clock.Manual
	net *Network
	got map[string][]any
}

func newRig(seed int64, cfg LinkConfig, nodes ...string) *rig {
	r := &rig{clk: clock.NewManual(t0), got: map[string][]any{}}
	r.net = New(r.clk, seed, cfg)
	for _, id := range nodes {
		id := id
		r.net.Register(id, func(from string, msg any) {
			r.got[id] = append(r.got[id], fmt.Sprintf("%s:%v", from, msg))
		})
	}
	return r
}

func TestDeliveryHappensExactlyAfterLatency(t *testing.T) {
	r := newRig(1, LinkConfig{Latency: 10 * time.Millisecond}, "a", "b")
	r.net.Send("a", "b", "hola")
	r.clk.Advance(9 * time.Millisecond)
	if len(r.got["b"]) != 0 {
		t.Fatal("llegó antes de la latencia")
	}
	r.clk.Advance(time.Millisecond)
	if !reflect.DeepEqual(r.got["b"], []any{"a:hola"}) {
		t.Fatalf("recibido: %v", r.got["b"])
	}
	last := r.net.Trace()[len(r.net.Trace())-1]
	if last.Kind != "delivered" || last.At != 10*time.Millisecond {
		t.Fatalf("evento final: %v", last)
	}
}

func historyOf(seed int64) []string {
	r := newRig(seed, LinkConfig{Latency: 5 * time.Millisecond, Jitter: 20 * time.Millisecond, Loss: 0.3, Duplicate: 0.1}, "a", "b")
	for i := 0; i < 200; i++ {
		r.net.Send("a", "b", i)
		r.clk.Advance(3 * time.Millisecond)
	}
	r.clk.Advance(time.Second)
	var h []string
	for _, e := range r.net.Trace() {
		h = append(h, e.String())
	}
	return h
}

func TestSameSeedSameHistoryDifferentSeedDifferentHistory(t *testing.T) {
	if !reflect.DeepEqual(historyOf(42), historyOf(42)) {
		t.Fatal("la misma semilla debe dar la misma historia")
	}
	if reflect.DeepEqual(historyOf(42), historyOf(43)) {
		t.Fatal("semillas distintas deberían dar historias distintas")
	}
}

func TestLossRateIsRoughlyConfigured(t *testing.T) {
	r := newRig(7, LinkConfig{Loss: 0.3}, "a", "b")
	for i := 0; i < 1000; i++ {
		r.net.Send("a", "b", i)
	}
	r.clk.Advance(time.Second)
	lost := r.net.Count("dropped", ReasonLost)
	if lost < 250 || lost > 350 {
		t.Fatalf("pérdidas = %d, esperaba ~300", lost)
	}
	if r.net.Count("delivered", "")+lost != 1000 {
		t.Fatal("cada mensaje debe entregarse o perderse")
	}
}

func TestPartitionBlocksAcrossGroupsBothWaysAndHealRestores(t *testing.T) {
	r := newRig(1, LinkConfig{Latency: time.Millisecond}, "a", "b", "c")
	r.net.Partition([]string{"a", "b"}, []string{"c"})
	r.net.Send("a", "b", "x") // mismo grupo
	r.net.Send("a", "c", "y") // cruza
	r.net.Send("c", "a", "z") // cruza al revés
	r.clk.Advance(time.Second)
	if len(r.got["b"]) != 1 || len(r.got["c"]) != 0 || len(r.got["a"]) != 0 {
		t.Fatalf("got = %v", r.got)
	}
	if r.net.Count("dropped", ReasonPartitioned) != 2 {
		t.Fatal("dos envíos debían descartarse por partición")
	}
	r.net.Heal()
	r.net.Send("a", "c", "tras-heal")
	r.clk.Advance(time.Second)
	if !reflect.DeepEqual(r.got["c"], []any{"a:tras-heal"}) {
		t.Fatalf("tras Heal debía llegar: %v", r.got["c"])
	}
}

func TestHealDoesNotRedeliverWhatWasLost(t *testing.T) {
	r := newRig(1, LinkConfig{Latency: time.Millisecond}, "a", "b")
	r.net.Partition([]string{"a"}, []string{"b"})
	r.net.Send("a", "b", "perdido")
	r.net.Heal()
	r.clk.Advance(time.Second)
	if len(r.got["b"]) != 0 {
		t.Fatal("Heal no debe reentregar mensajes descartados")
	}
}

func TestMessageInFlightIsDroppedIfPartitionStartsBeforeDelivery(t *testing.T) {
	r := newRig(1, LinkConfig{Latency: 50 * time.Millisecond}, "a", "b")
	r.net.Send("a", "b", "en-vuelo")
	r.clk.Advance(10 * time.Millisecond)
	r.net.Partition([]string{"a"}, []string{"b"})
	r.clk.Advance(time.Second)
	if len(r.got["b"]) != 0 || r.net.Count("dropped", ReasonInFlight) != 1 {
		t.Fatalf("got=%v trace=%v", r.got, r.net.Trace())
	}
}

func TestAsymmetricBlock(t *testing.T) {
	r := newRig(1, LinkConfig{}, "a", "b")
	r.net.Block("a", "b")
	r.net.Send("a", "b", "no")
	r.net.Send("b", "a", "si")
	r.clk.Advance(time.Millisecond)
	if len(r.got["b"]) != 0 || len(r.got["a"]) != 1 {
		t.Fatalf("got = %v", r.got)
	}
}

func TestDownNodeNeitherSendsNorReceivesAndNothingIsQueued(t *testing.T) {
	r := newRig(1, LinkConfig{Latency: time.Millisecond}, "a", "b")
	r.net.SetDown("b", true)
	r.net.Send("a", "b", "x")
	r.net.Send("b", "a", "y")
	r.clk.Advance(time.Second)
	if len(r.got["a"])+len(r.got["b"]) != 0 {
		t.Fatalf("got = %v", r.got)
	}
	r.net.SetDown("b", false)
	r.clk.Advance(time.Second)
	if len(r.got["b"]) != 0 {
		t.Fatal("un nodo recuperado no recibe lo que se envió mientras estaba caído")
	}
	r.net.Send("a", "b", "z")
	r.clk.Advance(time.Second)
	if len(r.got["b"]) != 1 {
		t.Fatal("tras recuperarse debe recibir de nuevo")
	}
}

func TestNodeThatCrashesWhileMessageInFlightDropsIt(t *testing.T) {
	r := newRig(1, LinkConfig{Latency: 20 * time.Millisecond}, "a", "b")
	r.net.Send("a", "b", "x")
	r.clk.Advance(5 * time.Millisecond)
	r.net.SetDown("b", true)
	r.clk.Advance(time.Second)
	if r.net.Count("dropped", ReasonReceiverDown) != 1 {
		t.Fatalf("trace = %v", r.net.Trace())
	}
}

func TestDuplicateDeliversTwice(t *testing.T) {
	r := newRig(1, LinkConfig{Latency: time.Millisecond, Duplicate: 1}, "a", "b")
	r.net.Send("a", "b", "dup")
	r.clk.Advance(time.Second)
	if len(r.got["b"]) != 2 {
		t.Fatalf("got = %v", r.got["b"])
	}
}

func TestPerLinkConfigModelsASlowNode(t *testing.T) {
	r := newRig(1, LinkConfig{Latency: time.Millisecond}, "a", "b", "c")
	r.net.SetLink("a", "c", LinkConfig{Latency: 500 * time.Millisecond})
	r.net.Send("a", "b", "rapido")
	r.net.Send("a", "c", "lento")
	r.clk.Advance(10 * time.Millisecond)
	if len(r.got["b"]) != 1 || len(r.got["c"]) != 0 {
		t.Fatalf("got = %v", r.got)
	}
	r.clk.Advance(time.Second)
	if len(r.got["c"]) != 1 {
		t.Fatal("el mensaje lento debía llegar al final")
	}
}

// Ejemplo del enfoque del curso (m00): un timeout es EVIDENCIA de espera, no
// PRUEBA de caída. «a» sospecha de «b» porque no responde a tiempo; tras Heal
// «b» sigue vivo y la sospecha se retira.
func TestExampleTimeoutIsSuspicionNotProofOfCrash(t *testing.T) {
	clk := clock.NewManual(t0)
	net := New(clk, 1, LinkConfig{Latency: 5 * time.Millisecond})
	suspected := false
	var pending clock.Timer

	net.Register("b", func(from string, msg any) { net.Send("b", from, "pong") })
	net.Register("a", func(from string, msg any) {
		if msg == "pong" {
			pending.Stop() // llegó la respuesta: no hay sospecha
			suspected = false
		}
	})
	ping := func() {
		net.Send("a", "b", "ping")
		pending = clk.AfterFunc(100*time.Millisecond, func() { suspected = true })
	}

	net.Partition([]string{"a"}, []string{"b"})
	ping()
	clk.Advance(150 * time.Millisecond)
	if !suspected {
		t.Fatal("sin respuesta, a debe sospechar de b")
	}

	net.Heal()
	ping()
	clk.Advance(150 * time.Millisecond)
	if suspected {
		t.Fatal("b respondió tras Heal: la sospecha debía retirarse (b nunca estuvo caído)")
	}
}

func TestConcurrentSendsAreRaceFree(t *testing.T) {
	clk := clock.NewManual(t0)
	net := New(clk, 1, LinkConfig{Latency: time.Millisecond, Loss: 0.2})
	var mu sync.Mutex
	delivered := 0
	net.Register("b", func(string, any) { mu.Lock(); delivered++; mu.Unlock() })
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				net.Send("a", "b", i)
			}
		}()
	}
	wg.Wait()
	clk.Advance(time.Second)
	if net.Count("sent", "") != 800 || delivered != net.Count("delivered", "") {
		t.Fatalf("sent=%d delivered=%d trace=%d", net.Count("sent", ""), delivered, net.Count("delivered", ""))
	}
}
