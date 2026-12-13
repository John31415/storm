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
		"STORM_NODE_ID": "n1", "STORM_LISTEN": addr, "STORM_DATA_DIR": dir, "STORM_META_PEERS": "n1=" + addr,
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
	// Temporizadores incoherentes: se rechazan todos a la vez.
	stop = runMeta(t, freeAddr(t), t.TempDir(), map[string]string{"STORM_META_RPC_TIMEOUT_MS": "900"})
	time.Sleep(200 * time.Millisecond)
	if err := stop(); err == nil {
		t.Fatal("RPC_TIMEOUT >= ELECTION_MIN debía rechazarse al arrancar")
	}
}
