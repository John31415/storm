package nodeinit

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

type safeBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *safeBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func sleeper(name string) Spec {
	return Spec{Name: name, Argv: []string{"sh", "-c", "exec sleep 100"}}
}

type rig struct {
	sup      *Supervisor
	logs     *safeBuf
	cancel   context.CancelFunc
	finished chan struct{} // se cierra cuando Run devuelve
	err      error         // resultado de Run (válido tras finished)
}

func launch(t *testing.T, pol Policy, specs ...Spec) *rig {
	t.Helper()
	logs := &safeBuf{}
	sup := &Supervisor{
		Specs: specs, Policy: pol, RunDir: t.TempDir(), Grace: 500 * time.Millisecond,
		PollEvery: 20 * time.Millisecond,
		Log:       slog.New(slog.NewJSONHandler(logs, nil)),
		Stdout:    io.Discard, Stderr: io.Discard,
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &rig{sup: sup, logs: logs, cancel: cancel, finished: make(chan struct{})}
	go func() { r.err = sup.Run(ctx); close(r.finished) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-r.finished:
		case <-time.After(5 * time.Second):
		}
	})
	return r
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timeout esperando: %s", what)
}

func (r *rig) pid(name string) int {
	b, err := os.ReadFile(r.sup.pidFile(name))
	if err != nil {
		return 0
	}
	n, _ := strconv.Atoi(strings.TrimSpace(string(b)))
	return n
}

func alive(pid int) bool { return pid > 0 && syscall.Kill(pid, 0) == nil }

func TestStartsEveryProcessAndWritesPidFiles(t *testing.T) {
	r := launch(t, Policy{Restart: RestartNever}, sleeper("meta"), sleeper("store"))
	waitFor(t, "pid files", func() bool { return r.pid("meta") > 0 && r.pid("store") > 0 })
	if !alive(r.pid("meta")) || !alive(r.pid("store")) || r.pid("meta") == r.pid("store") {
		t.Fatal("cada proceso debe estar vivo y tener su propio pid")
	}
}

func TestNeverPolicyLeavesKilledProcessDeadAndSiblingsUntouched(t *testing.T) {
	r := launch(t, Policy{Restart: RestartNever}, sleeper("meta"), sleeper("store"))
	waitFor(t, "pids", func() bool { return r.pid("meta") > 0 && r.pid("store") > 0 })
	metaPid, storePid := r.pid("meta"), r.pid("store")
	_ = syscall.Kill(metaPid, syscall.SIGKILL) // F1: fallo real de un proceso
	waitFor(t, "pid file removed", func() bool { return r.pid("meta") == 0 })
	time.Sleep(150 * time.Millisecond)
	if r.pid("meta") != 0 {
		t.Fatal("con never no debe reiniciarse")
	}
	if !alive(storePid) || r.pid("store") != storePid {
		t.Fatal("matar un proceso no debe afectar a sus hermanos")
	}
	if !strings.Contains(r.logs.String(), `"signal":"killed"`) {
		t.Fatalf("falta process_exited con signal=killed:\n%s", r.logs.String())
	}
	select {
	case <-r.finished:
		err := r.err
		t.Fatalf("el supervisor no debía terminar mientras quede un proceso: %v", err)
	default:
	}
}

func TestOnFailureRestartsWithNewPid(t *testing.T) {
	r := launch(t, Policy{Restart: RestartOnFailure, Delay: 30 * time.Millisecond, MaxRestarts: 2}, sleeper("meta"))
	waitFor(t, "pid", func() bool { return r.pid("meta") > 0 })
	old := r.pid("meta")
	_ = syscall.Kill(old, syscall.SIGKILL)
	waitFor(t, "nuevo pid", func() bool { p := r.pid("meta"); return p > 0 && p != old })
	if !alive(r.pid("meta")) {
		t.Fatal("el proceso reiniciado debe estar vivo")
	}
	if !strings.Contains(r.logs.String(), "process_restart_scheduled") {
		t.Fatal("falta el evento de reinicio programado")
	}
}

func TestOnFailureStopsAfterMaxRestarts(t *testing.T) {
	crasher := Spec{Name: "meta", Argv: []string{"sh", "-c", "exit 3"}}
	r := launch(t, Policy{Restart: RestartOnFailure, Delay: 10 * time.Millisecond, MaxRestarts: 2}, crasher)
	select {
	case <-r.finished:
		err := r.err
		if !errors.Is(err, ErrAllExited) {
			t.Fatalf("error inesperado: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("debía rendirse tras MaxRestarts")
	}
	if got := strings.Count(r.logs.String(), "process_started"); got != 3 {
		t.Fatalf("arranques = %d, esperaba 1 inicial + 2 reinicios", got)
	}
}

func TestCleanExitIsNotRestarted(t *testing.T) {
	ok := Spec{Name: "meta", Argv: []string{"sh", "-c", "exit 0"}}
	r := launch(t, Policy{Restart: RestartOnFailure, Delay: 10 * time.Millisecond, MaxRestarts: 5}, ok, sleeper("store"))
	time.Sleep(200 * time.Millisecond)
	if strings.Count(r.logs.String(), "process_started") != 2 {
		t.Fatal("una salida con código 0 no debe reiniciarse")
	}
}

func TestControlFileRestartsADeadProcess(t *testing.T) {
	r := launch(t, Policy{Restart: RestartNever}, sleeper("meta"), sleeper("store"))
	waitFor(t, "pids", func() bool { return r.pid("meta") > 0 })
	old := r.pid("meta")
	_ = syscall.Kill(old, syscall.SIGKILL)
	waitFor(t, "muerto", func() bool { return r.pid("meta") == 0 })

	ctl := filepath.Join(r.sup.RunDir, "control", "start-meta")
	if err := os.WriteFile(ctl, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "arrancado de nuevo", func() bool { p := r.pid("meta"); return p > 0 && p != old })
	waitFor(t, "fichero de control consumido", func() bool { _, err := os.Stat(ctl); return err != nil })
}

func TestControlFileForUnknownOrRunningProcessIsIgnoredAndConsumed(t *testing.T) {
	r := launch(t, Policy{Restart: RestartNever}, sleeper("meta"))
	waitFor(t, "pid", func() bool { return r.pid("meta") > 0 })
	pid := r.pid("meta")
	for _, n := range []string{"start-meta", "start-fantasma"} {
		_ = os.WriteFile(filepath.Join(r.sup.RunDir, "control", n), nil, 0o644)
	}
	waitFor(t, "consumidos", func() bool {
		e, _ := os.ReadDir(filepath.Join(r.sup.RunDir, "control"))
		return len(e) == 0
	})
	if r.pid("meta") != pid {
		t.Fatal("arrancar uno que ya corre no debe crear otro")
	}
}

func TestGracefulShutdownStopsEverythingAndReturnsNil(t *testing.T) {
	r := launch(t, Policy{Restart: RestartNever}, sleeper("meta"), sleeper("store"))
	waitFor(t, "pids", func() bool { return r.pid("meta") > 0 && r.pid("store") > 0 })
	pids := []int{r.pid("meta"), r.pid("store")}
	r.cancel()
	select {
	case <-r.finished:
		err := r.err
		if err != nil {
			t.Fatalf("el apagado ordenado debe devolver nil: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("el apagado no terminó")
	}
	waitFor(t, "procesos muertos", func() bool { return !alive(pids[0]) && !alive(pids[1]) })
}

func TestProcessIgnoringSigtermIsKilledAfterGrace(t *testing.T) {
	stubborn := Spec{Name: "meta", Argv: []string{"sh", "-c", `trap "" TERM; while true; do sleep 1; done`}}
	r := launch(t, Policy{Restart: RestartNever}, stubborn)
	waitFor(t, "pid", func() bool { return r.pid("meta") > 0 })
	pid := r.pid("meta")
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	r.cancel()
	<-r.finished
	if time.Since(start) < r.sup.Grace {
		t.Fatal("debía esperar la gracia antes de matar")
	}
	waitFor(t, "muerto", func() bool { return !alive(pid) })
	if !strings.Contains(r.logs.String(), "process_killed_after_grace") {
		t.Fatal("falta process_killed_after_grace")
	}
}

func TestShutdownAlsoKillsGrandchildrenOfTheProcessGroup(t *testing.T) {
	parent := Spec{Name: "worker", Argv: []string{"sh", "-c", `sleep 100 & echo $! > ` + "CHILD" + `; wait`}}
	dir := t.TempDir()
	childFile := filepath.Join(dir, "child.pid")
	parent.Argv[2] = strings.ReplaceAll(parent.Argv[2], "CHILD", childFile)
	r := launch(t, Policy{Restart: RestartNever}, parent)
	waitFor(t, "hijo", func() bool { _, err := os.Stat(childFile); return err == nil })
	b, _ := os.ReadFile(childFile)
	child, _ := strconv.Atoi(strings.TrimSpace(string(b)))
	if !alive(child) {
		t.Fatal("el nieto debía estar vivo")
	}
	r.cancel()
	<-r.finished
	waitFor(t, "nieto muerto", func() bool { return !alive(child) })
}

func TestReturnsErrAllExitedWhenNothingIsLeft(t *testing.T) {
	r := launch(t, Policy{Restart: RestartNever}, Spec{Name: "meta", Argv: []string{"sh", "-c", "exit 1"}})
	select {
	case <-r.finished:
		err := r.err
		if !errors.Is(err, ErrAllExited) {
			t.Fatalf("error inesperado: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("debía terminar")
	}
}

func TestMissingBinaryIsReportedNotFatalToTheOthers(t *testing.T) {
	r := launch(t, Policy{Restart: RestartNever},
		Spec{Name: "meta", Argv: []string{"/no/existe"}}, sleeper("store"))
	waitFor(t, "store", func() bool { return r.pid("store") > 0 })
	if !strings.Contains(r.logs.String(), "process_start_failed") {
		t.Fatal("falta process_start_failed")
	}
}
