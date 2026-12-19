package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/John31415/storm/internal/service"
)

// Un clúster de UNA réplica (quórum 1) ejercita el cableado real de main: configuración
// por entorno, WAL, Raft, rutas y apagado ordenado, y su reinicio desde disco.
func freeAddr(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func runMeta(t *testing.T, addr, dir string, extra map[string]string) (stop func() error) {
	t.Helper()
	env := map[string]string{
		"STORM_NODE_ID": "n1", "STORM_META_MIN_REPLICAS": "1", "STORM_LISTEN": addr, "STORM_DATA_DIR": dir, "STORM_META_PEERS": "n1=" + addr,
		"STORM_TOKEN_CLIENT": "tc", "STORM_TOKEN_WORKER": "tw", "STORM_TOKEN_NODE": "tn",
		"STORM_META_HEARTBEAT_MS": "20", "STORM_META_ELECTION_MIN_MS": "100", "STORM_META_ELECTION_MAX_MS": "200",
		"STORM_META_RPC_TIMEOUT_MS": "50",
	}
	for k, v := range extra {
		env[k] = v
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- service.Run(ctx, service.Options{Component: "meta", Setup: setup}, func(k string) string { return env[k] }, io.Discard)
	}()
	return func() error {
		cancel()
		select {
		case err := <-done:
			return err
		case <-time.After(10 * time.Second):
			t.Fatal("meta no se apagó")
			return nil
		}
	}
}

func call(t *testing.T, method, url string, body any) (int, map[string]any) {
	t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, url, rd)
	req.Header.Set("Authorization", "Bearer tc")
	resp, err := (&http.Client{Timeout: 2 * time.Second}).Do(req)
	if err != nil {
		return 0, nil
	}
	defer resp.Body.Close()
	var out map[string]any
	b, _ := io.ReadAll(resp.Body)
	_ = json.Unmarshal(b, &out)
	return resp.StatusCode, out
}

func waitStatus(t *testing.T, method, url string, body any, want int) map[string]any {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if st, out := call(t, method, url, body); st == want {
			return out
		}
	}
	t.Fatalf("%s %s: nunca llegó a %d", method, url, want)
	return nil
}

func TestMetaProcessServesPersistsAndShutsDownCleanly(t *testing.T) {
	addr, dir := freeAddr(t), t.TempDir()
	base := "http://" + addr
	stop := runMeta(t, addr, dir, nil)
	ds := map[string]any{"id": "d-1", "name": "auto-mpg", "path": "a.csv", "format": "csv", "size_bytes": 1}
	waitStatus(t, "POST", base+"/v1/datasets", ds, 201)
	waitStatus(t, "POST", base+"/v1/jobs", map[string]any{"id": "j-1", "dataset_id": "d-1", "algorithm": "mlp"}, 201)
	if st, _ := call(t, "GET", base+"/healthz", nil); st != 200 {
		t.Fatalf("healthz: %d", st)
	}
	if err := stop(); err != nil {
		t.Fatalf("apagado ordenado: %v", err)
	}

	// Reinicio sobre el MISMO directorio: el estado se reconstruye desde el WAL.
	stop = runMeta(t, addr, dir, nil)
	defer stop()
	got := waitStatus(t, "GET", base+"/v1/jobs/j-1", nil, 200)
	if got["status"] != "PENDING" || got["dataset_id"] != "d-1" {
		t.Fatalf("job recuperado: %v", got)
	}
	waitStatus(t, "POST", base+"/v1/jobs", map[string]any{"id": "j-1", "dataset_id": "d-1", "algorithm": "mlp"}, 200) // idempotente tras reiniciar
}

func callAs(token, method, url string, body any) (int, []byte) {
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, url, rd)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := (&http.Client{Timeout: 2 * time.Second}).Do(req)
	if err != nil {
		return 0, nil
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

func objectOf(b []byte) map[string]any {
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	return m
}

// Ciclo completo con el proceso real (una réplica, Raft de verdad, reloj real): un worker se
// registra, el SCHEDULER del líder le asigna el job, lo recibe por claim, lo arranca y lo
// confirma; el modelo queda creado y el worker figura en GET /v1/workers.
func TestMetaProcessSchedulesAndCompletesAJobForARegisteredWorker(t *testing.T) {
	addr, dir := freeAddr(t), t.TempDir()
	base := "http://" + addr
	stop := runMeta(t, addr, dir, map[string]string{"STORM_META_SCHED_TICK_MS": "20", "STORM_WORKER_HEARTBEAT_MS": "100"})
	defer stop()
	ds := map[string]any{"id": "d-1", "name": "auto-mpg", "path": "a.csv", "format": "csv", "size_bytes": 1}
	waitStatus(t, "POST", base+"/v1/datasets", ds, 201)
	waitStatus(t, "POST", base+"/v1/jobs", map[string]any{"id": "j-1", "dataset_id": "d-1", "algorithm": "linear_regression"}, 201)

	var reg map[string]any
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		st, b := callAs("tw", "POST", base+"/v1/workers/register",
			map[string]any{"node_id": "w1", "addr": "w1:7003", "cpus": 2, "slots": 1, "nonce": "boot-1"})
		if st == 200 {
			reg = objectOf(b)
			break
		}
	}
	if reg == nil || reg["incarnation"].(float64) != 1 {
		t.Fatalf("register: %v", reg)
	}
	inc := reg["incarnation"]

	// El scheduler (no el test) asigna el job.
	var attempt float64
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if st, j := call(t, "GET", base+"/v1/jobs/j-1", nil); st == 200 && j["worker"] == "w1" {
			attempt = j["attempt"].(float64)
			break
		}
	}
	if attempt != 1 {
		t.Fatalf("el scheduler no asignó el job a w1 (attempt=%v)", attempt)
	}
	ident := map[string]any{"node_id": "w1", "incarnation": inc, "free_slots": 1, "running": []any{}}
	st, b := callAs("tw", "POST", base+"/v1/workers/claim", ident)
	as, _ := objectOf(b)["assignments"].([]any)
	if st != 200 || len(as) != 1 || as[0].(map[string]any)["job_id"] != "j-1" {
		t.Fatalf("claim: %d %s", st, b)
	}
	ev := map[string]any{"node_id": "w1", "incarnation": inc, "attempt": 1}
	if st, b := callAs("tw", "POST", base+"/v1/jobs/j-1/started", ev); st != 200 {
		t.Fatalf("started: %d %s", st, b)
	}
	ev["artifact"] = map[string]any{"key": "models/j-1/1/model.joblib", "checksum": "sha256:x", "size": 1, "replicas": []string{"n1"}}
	ev["metrics"] = map[string]any{"r2": 0.79}
	if st, b := callAs("tw", "POST", base+"/v1/jobs/j-1/commit", ev); st != 200 || objectOf(b)["status"] != "SUCCEEDED" {
		t.Fatalf("commit: %d %s", st, b)
	}
	st, b = callAs("tc", "GET", base+"/v1/workers", nil)
	var ws []map[string]any
	_ = json.Unmarshal(b, &ws)
	if st != 200 || len(ws) != 1 || ws[0]["hostname"] != "w1" || ws[0]["status"] != "ALIVE" {
		t.Fatalf("workers: %d %s", st, b)
	}
}

func TestMetaRefusesToStartWithTheWrongPeerSetOrBadSettings(t *testing.T) {
	addr, dir := freeAddr(t), t.TempDir()
	stop := runMeta(t, addr, dir, nil)
	waitStatus(t, "GET", "http://"+addr+"/v1/jobs", nil, 200)
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	// Mismo directorio, otro conjunto de pares: el WAL lo rechaza.
	other := freeAddr(t)
	stop = runMeta(t, other, dir, map[string]string{"STORM_META_PEERS": "n1=" + other + ",n2=127.0.0.1:1"})
	time.Sleep(300 * time.Millisecond)
	if err := stop(); err == nil {
		t.Fatal("debía negarse a arrancar con otro conjunto de pares")
	}
	// Parámetros de workers incoherentes (lease < 3 × latido): también se rechazan.
	stop = runMeta(t, freeAddr(t), t.TempDir(), map[string]string{"STORM_META_LEASE_MS": "2000"})
	time.Sleep(200 * time.Millisecond)
	if err := stop(); err == nil {
		t.Fatal("LEASE_MS < 3 × HEARTBEAT_MS debía rechazarse al arrancar")
	}
	// Temporizadores incoherentes: se rechazan todos a la vez.
	stop = runMeta(t, freeAddr(t), t.TempDir(), map[string]string{"STORM_META_RPC_TIMEOUT_MS": "900"})
	time.Sleep(200 * time.Millisecond)
	if err := stop(); err == nil {
		t.Fatal("RPC_TIMEOUT >= ELECTION_MIN debía rechazarse al arrancar")
	}
}
