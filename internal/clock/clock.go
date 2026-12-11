// Package clock abstrae el tiempo para que Raft, los leases y los detectores de
// fallos se puedan probar sin esperas reales ni dependencia del planificador.
//
// Hay dos implementaciones: Real (producción) y Manual (tests y campañas
// deterministas). En Manual el tiempo solo avanza con Advance, y los callbacks
// de AfterFunc se ejecutan de forma SÍNCRONA dentro de Advance, en orden de
// vencimiento (empates por orden de creación). Así, con un solo hilo, dos
// ejecuciones producen exactamente la misma historia.
package clock

import "time"

// Timer es lo que devuelve AfterFunc. Stop devuelve true si logró evitar que
// el callback se ejecute.
type Timer interface{ Stop() bool }

// Clock es la única fuente de tiempo permitida en la lógica distribuida.
type Clock interface {
	Now() time.Time
	Since(t time.Time) time.Duration
	// AfterFunc ejecuta f cuando pasen d. En Real corre en su propia goroutine;
	// en Manual corre dentro de Advance.
	AfterFunc(d time.Duration, f func()) Timer
	// After entrega la hora en un canal con búfer 1 cuando pasen d.
	After(d time.Duration) <-chan time.Time
}

// Real usa el reloj del sistema.
type Real struct{}

func (Real) Now() time.Time                  { return time.Now() }
func (Real) Since(t time.Time) time.Duration { return time.Since(t) }
func (Real) AfterFunc(d time.Duration, f func()) Timer {
	return time.AfterFunc(d, f)
}
func (Real) After(d time.Duration) <-chan time.Time { return time.After(d) }
