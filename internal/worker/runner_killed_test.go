//go:build linux

package worker

import (
	"context"
	"errors"
	"testing"
)

// Una muerte por señal ajena se distingue de una salida con error: solo la primera se reintenta.
func TestExecRunnerDistinguishesSignalFromExitError(t *testing.T) {
	for _, c := range []struct {
		name, script string
		killed       bool
	}{
		{"signal", "kill -9 $$", true},
		{"exit_error", "exit 3", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := ExecRunner{Argv: []string{"sh", "-c", c.script}}.Run(context.Background(), RunnerInput{})
			if err == nil {
				t.Fatal("se esperaba un error")
			}
			if got := errors.Is(err, ErrRunnerKilled); got != c.killed {
				t.Fatalf("ErrRunnerKilled = %v, se esperaba %v (%v)", got, c.killed, err)
			}
		})
	}
}
