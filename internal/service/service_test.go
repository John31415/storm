package service

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/John31415/storm/internal/config"
)

type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}
func (l *lockedBuf) String() string { l.mu.Lock(); defer l.mu.Unlock(); return l.b.String() }

func envFor(component string) func(string) string {
	m := map[string]string{
		"STORM_NODE_ID": "n1", "STORM_LISTEN": "127.0.0.1:0", "STORM_DATA_DIR": t0(),
		"STORM_META_PEERS": "n1=127.0.0.1:7001", "STORM_STORE_PEERS": "n1=127.0.0.1:7002",
		"STORM_TOKEN_CLIENT": "tc", "STORM_TOKEN_WORKER": "tw", "STORM_TOKEN_NODE": "tn",
	}
	return func(k string) string { return m[k] }
}

func t0() string { return "/tmp" }

func start(t *testing.T, component string, register func(*http.ServeMux, Deps)) (addr string, logs *lockedBuf, stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	got := make(chan net.Addr, 1)
	logs = &lockedBuf{}
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Options{Component: component, Register: register, OnListen: func(a net.Addr) { got <- a }}, envFor(component), logs)
	}()
	select {
	case a := <-got:
		addr = a.String()
	case err := <-done:
		t.Fatalf("el proceso salió al arrancar: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("no llegó a escuchar")
	}
	return addr, logs, func() error { cancel(); return <-done }
}

func TestEachComponentStartsAndAnswersHealthz(t *testing.T) {
	for _, comp := range []string{config.Meta, config.Store, config.Worker} {
		t.Run(comp, func(t *testing.T) {
			addr, logs, stop := start(t, comp, nil)
			resp, err := http.Get("http://" + addr + "/healthz")
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			var body map[string]any
			_ = json.NewDecoder(resp.Body).Decode(&body)
			if resp.StatusCode != 200 || body["status"] != "ok" || body["component"] != comp || body["node_id"] != "n1" {
				t.Fatalf("healthz inesperado: %d %v", resp.StatusCode, body)
			}
			if resp.Header.Get("X-Request-Id") == "" {
				t.Fatal("falta X-Request-Id en la respuesta")
			}
			if err := stop(); err != nil {
				t.Fatalf("el apagado ordenado debía terminar sin error: %v", err)
			}
			for _, want := range []string{`"event":"listening"`, `"event":"http_request"`, `"event":"shutting_down"`, `"component":"` + comp + `"`} {
				if !strings.Contains(logs.String(), want) {
					t.Errorf("falta %s en los logs:\n%s", want, logs.String())
				}
			}
		})
	}
}

func TestTokensNeverAppearInLogs(t *testing.T) {
	_, logs, stop := start(t, config.Meta, nil)
	_ = stop()
	for _, secret := range []string{`"tc"`, `"tw"`, `"tn"`, "Bearer"} {
		if strings.Contains(logs.String(), secret) {
			t.Fatalf("secreto %s filtrado en los logs:\n%s", secret, logs.String())
		}
	}
}

func TestRegisteredRoutesAreProtectedByRole(t *testing.T) {
	addr, _, stop := start(t, config.Meta, func(mux *http.ServeMux, d Deps) {
		mux.Handle("POST /v1/ping", d.Auth.Require("worker")(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(204)
		})))
	})
	defer stop()
	do := func(token string) int {
		req, _ := http.NewRequest("POST", "http://"+addr+"/v1/ping", nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if do("") != 401 || do("tc") != 403 || do("tw") != 204 {
		t.Fatal("matriz de roles inesperada")
	}
}

func TestInvalidConfigurationFailsFast(t *testing.T) {
	err := Run(context.Background(), Options{Component: config.Meta}, func(string) string { return "" }, &lockedBuf{})
	if err == nil || !strings.Contains(err.Error(), "configuración inválida") {
		t.Fatalf("error inesperado: %v", err)
	}
}

func TestPortAlreadyInUseIsReported(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	defer ln.Close()
	env := envFor(config.Meta)
	err := Run(context.Background(), Options{Component: config.Meta}, func(k string) string {
		if k == "STORM_LISTEN" {
			return ln.Addr().String()
		}
		return env(k)
	}, &lockedBuf{})
	if err == nil || !strings.Contains(err.Error(), "no se pudo escuchar") {
		t.Fatalf("error inesperado: %v", err)
	}
}
