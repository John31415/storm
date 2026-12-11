// Package nodeinit supervisa los procesos de un nodo (meta, store, worker, api).
//
// Es deliberadamente un supervisor MÍNIMO y SIN reinicio por defecto: en modo
// experimento, matar un proceso debe ser un fallo real y observable (F1), no algo
// que el supervisor tape. Cada proceso vive en su propio grupo, de modo que
// matar uno no afecta a sus hermanos y el apagado ordenado alcanza también a
// sus hijos (p. ej. el subproceso Python del worker).
//
// Interfaz para los scripts de fallo (sin sockets ni herramientas extra):
//   - PID de cada proceso:   <RunDir>/<nombre>.pid
//   - Arrancar uno caído:    touch <RunDir>/control/start-<nombre>   (F2)
package nodeinit

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	RestartNever     = "never"
	RestartOnFailure = "on-failure"
)

// Spec describe un proceso del nodo.
type Spec struct {
	Name   string
	Argv   []string
	Env    []string // adicionales a os.Environ(), "K=V"
	Listen string   // host:puerto donde debe responder /healthz ("" = no aplica)
}

// Policy es la política de reinicio.
type Policy struct {
	Restart     string        // never | on-failure
	Delay       time.Duration // espera antes de reiniciar
	MaxRestarts int           // tope por proceso (solo on-failure)
}

// ErrAllExited indica que no queda ningún proceso vivo ni reinicio pendiente.
var ErrAllExited = errors.New("todos los procesos del nodo terminaron")

type Supervisor struct {
	Specs     []Spec
	Policy    Policy
	RunDir    string
	Grace     time.Duration // espera tras SIGTERM antes de SIGKILL
	PollEvery time.Duration // frecuencia de lectura del directorio de control
	Log       *slog.Logger
	Stdout    io.Writer
	Stderr    io.Writer
}

type exitEvent struct {
	name string
	pid  int
	code int
	sig  string
}

func (s *Supervisor) pidFile(name string) string { return filepath.Join(s.RunDir, name+".pid") }

// Run arranca todos los procesos y los supervisa hasta que ctx se cancele
// (apagado ordenado, devuelve nil) o no quede ninguno (devuelve ErrAllExited).
func (s *Supervisor) Run(ctx context.Context) error {
	ctlDir := filepath.Join(s.RunDir, "control")
	if err := os.MkdirAll(ctlDir, 0o755); err != nil {
		return fmt.Errorf("no se pudo crear %s: %w", ctlDir, err)
	}
	specs := map[string]Spec{}
	for _, sp := range s.Specs {
		specs[sp.Name] = sp
	}
	exits := make(chan exitEvent, 4*len(s.Specs)+8)
	restarts := make(chan string, 4*len(s.Specs)+8)
	running := map[string]int{} // nombre -> pid
	pending := map[string]bool{}
	counts := map[string]int{}

	start := func(name string) {
		sp := specs[name]
		cmd := exec.Command(sp.Argv[0], sp.Argv[1:]...)
		cmd.Env = append(os.Environ(), sp.Env...)
		cmd.Stdout, cmd.Stderr = s.Stdout, s.Stderr
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := cmd.Start(); err != nil {
			s.Log.Error("process_start_failed", "name", name, "error", err.Error())
			return
		}
		pid := cmd.Process.Pid
		running[name] = pid
		_ = os.WriteFile(s.pidFile(name), []byte(strconv.Itoa(pid)+"\n"), 0o644)
		s.Log.Info("process_started", "name", name, "pid", pid)
		go func() {
			err := cmd.Wait()
			ev := exitEvent{name: name, pid: pid}
			if ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
				ev.code, ev.sig = -1, ws.Signal().String()
			} else if err != nil {
				ev.code = cmd.ProcessState.ExitCode()
			}
			exits <- ev
		}()
	}

	for _, sp := range s.Specs {
		start(sp.Name)
	}
	if len(running) == 0 {
		return ErrAllExited
	}
	tick := time.NewTicker(s.PollEvery)
	defer tick.Stop()

	for {
		select {
		case <-ctx.Done():
			s.shutdown(running, exits)
			return nil

		case ev := <-exits:
			if running[ev.name] == ev.pid {
				delete(running, ev.name)
				_ = os.Remove(s.pidFile(ev.name))
			}
			s.Log.Warn("process_exited", "name", ev.name, "pid", ev.pid, "exit_code", ev.code, "signal", ev.sig)
			abnormal := ev.code != 0
			if s.Policy.Restart == RestartOnFailure && abnormal && counts[ev.name] < s.Policy.MaxRestarts {
				counts[ev.name]++
				pending[ev.name] = true
				s.Log.Info("process_restart_scheduled", "name", ev.name, "attempt", counts[ev.name], "delay_ms", s.Policy.Delay.Milliseconds())
				name := ev.name
				time.AfterFunc(s.Policy.Delay, func() { restarts <- name })
			}

		case name := <-restarts:
			delete(pending, name)
			if _, alive := running[name]; !alive {
				start(name)
			}

		case <-tick.C:
			entries, _ := os.ReadDir(ctlDir)
			for _, e := range entries {
				name, ok := strings.CutPrefix(e.Name(), "start-")
				_ = os.Remove(filepath.Join(ctlDir, e.Name()))
				if _, known := specs[name]; !ok || !known {
					s.Log.Warn("control_ignored", "file", e.Name())
					continue
				}
				if _, alive := running[name]; alive {
					s.Log.Info("control_start_ignored_already_running", "name", name)
					continue
				}
				s.Log.Info("control_start", "name", name)
				counts[name] = 0
				start(name)
			}
		}
		if len(running) == 0 && len(pending) == 0 {
			return ErrAllExited
		}
	}
}

// shutdown pide parada ordenada (SIGTERM al grupo) y, pasada la gracia, SIGKILL.
func (s *Supervisor) shutdown(running map[string]int, exits <-chan exitEvent) {
	s.Log.Info("shutting_down", "processes", len(running))
	for _, pid := range running {
		_ = syscall.Kill(-pid, syscall.SIGTERM)
	}
	deadline := time.After(s.Grace)
	killed := false
	for len(running) > 0 {
		select {
		case ev := <-exits:
			if running[ev.name] == ev.pid {
				delete(running, ev.name)
				_ = os.Remove(s.pidFile(ev.name))
				s.Log.Info("process_exited", "name", ev.name, "pid", ev.pid, "exit_code", ev.code, "signal", ev.sig)
			}
		case <-deadline:
			if killed {
				return
			}
			killed = true
			for name, pid := range running {
				s.Log.Warn("process_killed_after_grace", "name", name, "pid", pid)
				_ = syscall.Kill(-pid, syscall.SIGKILL)
			}
			deadline = time.After(2 * time.Second)
		}
	}
}
