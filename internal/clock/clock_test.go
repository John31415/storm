package clock

import (
	"reflect"
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

func TestManualFiresInDeadlineOrderAndTiesByCreation(t *testing.T) {
	c := NewManual(t0)
	var got []string
	c.AfterFunc(30*time.Millisecond, func() { got = append(got, "c") })
	c.AfterFunc(10*time.Millisecond, func() { got = append(got, "a1") })
	c.AfterFunc(10*time.Millisecond, func() { got = append(got, "a2") }) // empate: después de a1
	c.AfterFunc(20*time.Millisecond, func() { got = append(got, "b") })
	c.Advance(25 * time.Millisecond)
	if !reflect.DeepEqual(got, []string{"a1", "a2", "b"}) {
		t.Fatalf("orden inesperado: %v", got)
	}
	c.Advance(5 * time.Millisecond)
	if !reflect.DeepEqual(got, []string{"a1", "a2", "b", "c"}) {
		t.Fatalf("orden final inesperado: %v", got)
	}
}

func TestNowInsideCallbackIsTheDeadline(t *testing.T) {
	c := NewManual(t0)
	var seen time.Time
	c.AfterFunc(40*time.Millisecond, func() { seen = c.Now() })
	c.Advance(time.Second)
	if !seen.Equal(t0.Add(40 * time.Millisecond)) {
		t.Fatalf("Now() en el callback = %v", seen.Sub(t0))
	}
	if !c.Now().Equal(t0.Add(time.Second)) {
		t.Fatal("tras Advance el reloj debe estar en el destino")
	}
}

func TestCallbacksCanScheduleTimersInsideTheSameAdvance(t *testing.T) {
	c := NewManual(t0)
	var at []time.Duration
	var tick func()
	tick = func() {
		at = append(at, c.Now().Sub(t0))
		c.AfterFunc(10*time.Millisecond, tick)
	}
	c.AfterFunc(10*time.Millisecond, tick)
	c.Advance(35 * time.Millisecond)
	want := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 30 * time.Millisecond}
	if !reflect.DeepEqual(at, want) {
		t.Fatalf("ticks = %v", at)
	}
}

func TestStop(t *testing.T) {
	c := NewManual(t0)
	fired := false
	tm := c.AfterFunc(10*time.Millisecond, func() { fired = true })
	if !tm.Stop() || tm.Stop() {
		t.Fatal("Stop debe devolver true una vez y false después")
	}
	c.Advance(time.Second)
	if fired || c.Pending() != 0 {
		t.Fatal("un temporizador detenido no debe ejecutarse")
	}
	done := c.AfterFunc(time.Millisecond, func() {})
	c.Advance(time.Second)
	if done.Stop() {
		t.Fatal("Stop tras disparar debe devolver false")
	}
}

func TestAfterChannel(t *testing.T) {
	c := NewManual(t0)
	ch := c.After(50 * time.Millisecond)
	select {
	case <-ch:
		t.Fatal("no debía disparar antes de tiempo")
	default:
	}
	c.Advance(50 * time.Millisecond)
	select {
	case got := <-ch:
		if !got.Equal(t0.Add(50 * time.Millisecond)) {
			t.Fatalf("hora entregada: %v", got.Sub(t0))
		}
	default:
		t.Fatal("debía haber disparado")
	}
}

func TestAdvanceToNext(t *testing.T) {
	c := NewManual(t0)
	if c.AdvanceToNext() {
		t.Fatal("sin temporizadores debe devolver false")
	}
	n := 0
	c.AfterFunc(7*time.Second, func() { n++ })
	if !c.AdvanceToNext() || n != 1 || c.Since(t0) != 7*time.Second {
		t.Fatalf("n=%d since=%v", n, c.Since(t0))
	}
}

func TestTimerStormIsCutInsteadOfHanging(t *testing.T) {
	c := NewManual(t0)
	var again func()
	again = func() { c.AfterFunc(0, again) }
	c.AfterFunc(0, again)
	defer func() {
		if recover() == nil {
			t.Fatal("debía abortar la tormenta de temporizadores")
		}
	}()
	c.Advance(time.Millisecond)
}

func TestRealClockBasics(t *testing.T) {
	var c Clock = Real{}
	done := make(chan struct{})
	c.AfterFunc(5*time.Millisecond, func() { close(done) })
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("el reloj real no disparó")
	}
	if !c.AfterFunc(time.Hour, func() {}).Stop() {
		t.Fatal("Stop debía funcionar")
	}
	if c.Since(c.Now().Add(-time.Second)) < time.Second {
		t.Fatal("Since inconsistente")
	}
}
