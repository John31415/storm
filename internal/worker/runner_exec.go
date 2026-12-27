//go:build linux

package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"syscall"
)

// ExecRunner lanza `python -m storm.worker.run` (PROTOCOLO §7) como proceso hijo en su
// PROPIO grupo de procesos: al cancelarse el contexto se mata el grupo entero (SIGKILL),
// así no sobreviven hijos del runner (hilos de BLAS, multiprocessing).
type ExecRunner struct {
	Argv   []string // por defecto: python3 -m storm.worker.run
	Env    []string // se añade a os.Environ()
	Stderr io.Writer
}

const maxRunnerOutput = 1 << 20

func (r ExecRunner) Run(ctx context.Context, in RunnerInput) (RunnerOutput, error) {
	argv := r.Argv
	if len(argv) == 0 {
		argv = []string{"python3", "-m", "storm.worker.run"}
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return RunnerOutput{}, err
	}
	// Pdeathsig: si el proceso `worker` muere (kill -9, F1), el kernel mata al runner. Sin esto el
	// runner, al estar en SU grupo (Setpgid), sobreviviría como huérfano. Pdeathsig se asocia al
	// HILO que hizo fork: lo fijamos a este hilo hasta que el runner termine.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	cmd := exec.Command(argv[0], argv[1:]...) // sin CommandContext: matamos el GRUPO nosotros
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	cmd.Env = append(append(os.Environ(), "OPENBLAS_NUM_THREADS=1", "OMP_NUM_THREADS=1"), r.Env...)
	cmd.Stdin = bytes.NewReader(payload)
	var stdout bytes.Buffer
	cmd.Stdout = &limited{w: &stdout, left: maxRunnerOutput}
	if r.Stderr != nil {
		cmd.Stderr = r.Stderr
	}
	if err := cmd.Start(); err != nil {
		return RunnerOutput{}, fmt.Errorf("no se pudo lanzar el runner: %w", err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case <-ctx.Done():
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		<-done
		return RunnerOutput{}, ctx.Err()
	case err := <-done:
		if ctx.Err() != nil {
			return RunnerOutput{}, ctx.Err()
		}
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ExitCode() == -1 { // -1: terminado por una señal
			return RunnerOutput{}, fmt.Errorf("%w: %v", ErrRunnerKilled, err)
		}
		if err != nil {
			return RunnerOutput{}, fmt.Errorf("el runner terminó mal: %w", err)
		}
	}
	line := strings.TrimSpace(stdout.String())
	if line == "" || strings.Contains(line, "\n") {
		return RunnerOutput{}, errors.New("salida del runner inválida: se esperaba una sola línea JSON")
	}
	var out RunnerOutput
	if err := json.Unmarshal([]byte(line), &out); err != nil {
		return RunnerOutput{}, fmt.Errorf("salida del runner inválida: %w", err)
	}
	return out, nil
}

type limited struct {
	w    *bytes.Buffer
	left int
}

func (l *limited) Write(p []byte) (int, error) {
	if len(p) > l.left {
		return 0, errors.New("salida del runner demasiado grande")
	}
	l.left -= len(p)
	return l.w.Write(p)
}
