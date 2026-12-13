package service

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func metaEnv() func(string) string {
	m := map[string]string{
		"STORM_NODE_ID": "n1", "STORM_LISTEN": "127.0.0.1:0", "STORM_META_PEERS": "n1=127.0.0.1:7001",
		"STORM_TOKEN_CLIENT": "c", "STORM_TOKEN_WORKER": "w", "STORM_TOKEN_NODE": "n",
	}
	return func(k string) string { return m[k] }
}

// Setup corre antes de escuchar, y su limpieza corre DESPUÉS del apagado del servidor.
func TestSetupRunsBeforeListeningAndCleanupAfterShutdown(t *testing.T) {
	var events []string
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Options{
			Component: "meta",
			Setup: func(ctx context.Context, mux *http.ServeMux, d Deps) (func(), error) {
				events = append(events, "setup")
				mux.HandleFunc("GET /ping", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("pong")) })
				return func() { events = append(events, "cleanup") }, nil
			},
		}, metaEnv(), io.Discard)
	}()
	time.Sleep(200 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if strings.Join(events, ",") != "setup,cleanup" {
		t.Fatalf("orden de eventos: %v", events)
	}
}

func TestSetupErrorStopsStartupBeforeListening(t *testing.T) {
	listened := false
	err := Run(context.Background(), Options{
		Component: "meta",
		Setup:     func(context.Context, *http.ServeMux, Deps) (func(), error) { return nil, errors.New("wal_corrupt") },
	}, metaEnv(), io.Discard)
	if err == nil || !strings.Contains(err.Error(), "wal_corrupt") || listened {
		t.Fatalf("err=%v", err)
	}
}
