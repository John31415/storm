package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/John31415/storm/internal/httpx"
)

func TestValidKey(t *testing.T) {
	for k, want := range map[string]bool{
		"models/j-1/2/model.joblib": true, "datasets/d/data": true,
		"../x": false, "a/../b": false, "/abs": false, "A/b": false, "": false, "a//b": false, "a/./b": false,
	} {
		if ValidKey(k) != want {
			t.Errorf("ValidKey(%q) = %v", k, !want)
		}
	}
}

func TestLocalSinkChecksumIdempotentAndConflict(t *testing.T) {
	root, src := t.TempDir(), filepath.Join(t.TempDir(), "m")
	os.WriteFile(src, []byte("modelo"), 0o600)
	s := LocalSink{Root: root, NodeID: "n2"}
	a, err := s.Put(context.Background(), "models/j/1/model.joblib", src)
	if err != nil || a.Size != 6 || len(a.Replicas) != 1 || a.Replicas[0] != "n2" || !strings.HasPrefix(a.Checksum, "sha256:") {
		t.Fatalf("%+v %v", a, err)
	}
	if got, _ := os.ReadFile(filepath.Join(root, "models/j/1/model.joblib")); string(got) != "modelo" {
		t.Fatal("contenido distinto")
	}
	if b, err := s.Put(context.Background(), "models/j/1/model.joblib", src); err != nil || b.Checksum != a.Checksum {
		t.Fatalf("no idempotente: %v", err)
	}
	os.WriteFile(src, []byte("otro"), 0o600)
	if _, err := s.Put(context.Background(), "models/j/1/model.joblib", src); err == nil {
		t.Fatal("debería rechazar otro contenido en la misma clave")
	}
	if _, err := s.Put(context.Background(), "../fuera", src); err == nil {
		t.Fatal("debería rechazar la clave")
	}
	ents, _ := os.ReadDir(filepath.Join(root, "models/j/1"))
	if len(ents) != 1 {
		t.Fatalf("quedaron temporales: %v", ents)
	}
}

func TestLocalDatasets(t *testing.T) {
	root := t.TempDir()
	os.MkdirAll(filepath.Join(root, "auto-mpg"), 0o755)
	os.WriteFile(filepath.Join(root, "auto-mpg/a.csv"), []byte("x"), 0o644)
	d := LocalDatasets{Root: root}
	if p, err := d.Materialize(context.Background(), DatasetRef{Path: "auto-mpg/a.csv"}); err != nil || p != "auto-mpg/a.csv" {
		t.Fatalf("%q %v", p, err)
	}
	for _, bad := range []string{"", "../etc/passwd", "/etc/passwd", "auto-mpg", "nope.csv"} {
		if _, err := d.Materialize(context.Background(), DatasetRef{Path: bad}); err == nil {
			t.Errorf("aceptó %q", bad)
		}
	}
}

func script(t *testing.T, body string) []string {
	p := filepath.Join(t.TempDir(), "r.sh")
	os.WriteFile(p, []byte("#!/bin/sh\n"+body), 0o755)
	return []string{"sh", p}
}

func TestExecRunnerParsesOneJSONLine(t *testing.T) {
	r := ExecRunner{Argv: script(t, `cat >/dev/null; echo '{"ok":true,"metrics":{"r2":0.8},"artifact_file":"model.joblib"}'`)}
	out, err := r.Run(context.Background(), RunnerInput{JobID: "j", Attempt: 1})
	if err != nil || !out.OK || out.ArtifactFile != "model.joblib" {
		t.Fatalf("%+v %v", out, err)
	}
}

func TestExecRunnerBadExitOrOutputIsAnError(t *testing.T) {
	for name, body := range map[string]string{
		"exit":     `cat >/dev/null; exit 3`,
		"vacío":    `cat >/dev/null`,
		"no-json":  `cat >/dev/null; echo hola`,
		"2 líneas": `cat >/dev/null; echo '{"ok":true}'; echo '{"ok":true}'`,
	} {
		if _, err := (ExecRunner{Argv: script(t, body)}).Run(context.Background(), RunnerInput{}); err == nil {
			t.Errorf("%s: debería ser error (runner_crashed)", name)
		}
	}
}

// El kill debe alcanzar a los HIJOS del runner (grupo de procesos), no solo al padre.
func TestExecRunnerKillReachesChildProcesses(t *testing.T) {
	pidf := filepath.Join(t.TempDir(), "child.pid")
	r := ExecRunner{Argv: script(t, `cat >/dev/null; sleep 60 & echo $! > `+pidf+`; wait`)}
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { _, err := r.Run(ctx, RunnerInput{}); errc <- err }()
	var pid int
	for i := 0; i < 200 && pid == 0; i++ {
		if b, err := os.ReadFile(pidf); err == nil {
			json.Unmarshal([]byte(strings.TrimSpace(string(b))), &pid)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if pid == 0 {
		t.Fatal("no arrancó el hijo")
	}
	cancel()
	select {
	case err := <-errc:
		if err == nil {
			t.Fatal("debería devolver ctx.Err()")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run no volvió tras cancelar")
	}
	for i := 0; i < 100; i++ {
		if !alive(pid) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	t.Fatalf("el hijo %d sigue vivo tras el kill: %s", pid, b)
}

// alive: un zombi (estado Z, muerto pero sin recoger por un PID 1 que no hace wait) no cuenta.
func alive(pid int) bool {
	if syscall.Kill(pid, 0) != nil {
		return false
	}
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return false
	}
	i := strings.LastIndex(string(b), ")")
	return i < 0 || len(b) < i+3 || b[i+2] != 'Z'
}

// --- HTTPMeta ---

func fakeNode(t *testing.T, handler http.HandlerFunc) string {
	s := httptest.NewServer(handler)
	t.Cleanup(s.Close)
	return strings.TrimPrefix(s.URL, "http://")
}

func apiErr(w http.ResponseWriter, status int, code string) {
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]string{"error": code, "detail": "x"})
}

func newHM(eps ...string) *HTTPMeta {
	return &HTTPMeta{Endpoints: eps, Client: httpx.NewClient(500*time.Millisecond, "w")}
}

func TestHTTPMetaSkipsNotLeaderAndRemembersLeader(t *testing.T) {
	var follower, leader int
	f := fakeNode(t, func(w http.ResponseWriter, r *http.Request) { follower++; apiErr(w, 503, "not_leader") })
	l := fakeNode(t, func(w http.ResponseWriter, r *http.Request) {
		leader++
		json.NewEncoder(w).Encode(map[string]any{"incarnation": 4, "heartbeat_ms": 1000, "lease_ms": 7000})
	})
	h := newHM(f, l)
	for i := 0; i < 3; i++ {
		resp, err := h.Register(context.Background(), RegisterReq{NodeID: "n1", Addr: "a", CPUs: 1, Slots: 1, Nonce: "x"})
		if err != nil || resp.Incarnation != 4 {
			t.Fatalf("%+v %v", resp, err)
		}
	}
	if follower != 1 || leader != 3 {
		t.Fatalf("follower=%d leader=%d: debería recordar al líder tras el primer acierto", follower, leader)
	}
}

func TestHTTPMetaDefinitive4xxIsNotRetriedElsewhere(t *testing.T) {
	var other int
	a := fakeNode(t, func(w http.ResponseWriter, r *http.Request) { apiErr(w, 409, "stale_attempt") })
	b := fakeNode(t, func(w http.ResponseWriter, r *http.Request) { other++ })
	err := newHM(a, b).Started(context.Background(), Ref{JobID: "j", Attempt: 1}, "n1", 1, time.Now())
	var e *Error
	if !asErr(err, &e) || e.Status != 409 || e.Code != "stale_attempt" || other != 0 {
		t.Fatalf("err=%v other=%d", err, other)
	}
	if !definitive(err) {
		t.Fatal("un 409 debe ser definitivo para el agente")
	}
}

func TestHTTPMetaNoQuorumIsUnknownNotDefinitive(t *testing.T) {
	a := fakeNode(t, func(w http.ResponseWriter, r *http.Request) { apiErr(w, 503, "no_quorum") })
	err := newHM(a).Commit(context.Background(), Ref{JobID: "j", Attempt: 1}, "n1", 1, time.Now(), Artifact{Key: "k"}, nil)
	if err == nil || definitive(err) {
		t.Fatalf("no_quorum debe reintentarse: %v", err)
	}
}

func TestHTTPMetaDeadEndpointFallsThroughAndClaim204IsEmpty(t *testing.T) {
	dead := fakeNode(t, func(w http.ResponseWriter, r *http.Request) {})
	srvs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	t.Cleanup(srvs.Close)
	deadAddr := "127.0.0.1:1" // conexión rechazada
	_ = dead
	as, err := newHM(deadAddr, strings.TrimPrefix(srvs.URL, "http://")).Claim(context.Background(), "n1", 1, 1, nil)
	if err != nil || len(as) != 0 {
		t.Fatalf("%v %v", as, err)
	}
}

func TestHTTPMetaSendsExactBodyShape(t *testing.T) {
	var got map[string]any
	a := fakeNode(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&got)
		if r.URL.Path != "/v1/jobs/j-9/commit" || r.Header.Get("Authorization") != "Bearer w" {
			t.Errorf("ruta/token: %s %s", r.URL.Path, r.Header.Get("Authorization"))
		}
	})
	at := time.Date(2026, 12, 17, 1, 2, 3, 4, time.UTC)
	err := newHM(a).Commit(context.Background(), Ref{JobID: "j-9", Attempt: 2}, "n3", 7, at,
		Artifact{Key: "models/j-9/2/m", Checksum: "sha256:z", Size: 5, Replicas: []string{"n3"}}, map[string]any{"r2": 1.0})
	if err != nil {
		t.Fatal(err)
	}
	art, _ := got["artifact"].(map[string]any)
	if got["node_id"] != "n3" || got["incarnation"] != float64(7) || got["attempt"] != float64(2) ||
		got["finished_at"] != "2026-12-17T01:02:03.000000004Z" || art["key"] != "models/j-9/2/m" || art["checksum"] != "sha256:z" {
		t.Fatalf("%v", got)
	}
}

// El runner no debe sobrevivir a la muerte del proceso worker (F1): el test relanza su propio
// binario como «agente», le hace SIGKILL y comprueba que el HIJO DIRECTO (el runner) muere.
// Límite declarado: Pdeathsig solo alcanza al hijo directo; un nieto del runner (p. ej. un
// multiprocessing de Python) podría sobrevivir. El runner actual no los crea.
func TestMain(m *testing.M) {
	if pidf := os.Getenv("STORM_TEST_AGENT_PIDFILE"); pidf != "" {
		argv := []string{"sh", "-c", `cat >/dev/null; echo $$ > ` + pidf + `; sleep 60`}
		ExecRunner{Argv: argv}.Run(context.Background(), RunnerInput{})
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestRunnerDiesWhenAgentIsKilled(t *testing.T) {
	pidf := filepath.Join(t.TempDir(), "child.pid")
	agent := exec.Command(os.Args[0])
	agent.Env = append(os.Environ(), "STORM_TEST_AGENT_PIDFILE="+pidf)
	if err := agent.Start(); err != nil {
		t.Fatal(err)
	}
	defer agent.Process.Kill()
	var pid int
	for i := 0; i < 300 && pid == 0; i++ {
		if b, err := os.ReadFile(pidf); err == nil {
			fmt.Sscan(strings.TrimSpace(string(b)), &pid)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if pid == 0 {
		t.Fatal("el runner no arrancó")
	}
	agent.Process.Kill()
	agent.Wait()
	for i := 0; i < 200; i++ {
		if !alive(pid) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("el runner %d sobrevivió a la muerte del agente", pid)
}
