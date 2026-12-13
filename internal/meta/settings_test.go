package meta_test

import (
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/John31415/storm/internal/meta"
)

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func envOf(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestSettingsDefaultsMatchDesign(t *testing.T) {
	s, err := meta.LoadSettings(envOf(nil))
	if err != nil || s != meta.DefaultSettings() {
		t.Fatalf("%+v %v", s, err)
	}
	if s.Heartbeat != 100*time.Millisecond || s.ElectionMin != 500*time.Millisecond || s.ElectionMax != time.Second || s.RPCTimeout != 300*time.Millisecond {
		t.Fatalf("los valores por defecto no son los de RAFT.md §6: %+v", s)
	}
}

func TestSettingsOverrideAndValidateAllAtOnce(t *testing.T) {
	s, err := meta.LoadSettings(envOf(map[string]string{"STORM_META_HEARTBEAT_MS": "50", "STORM_META_ELECTION_MIN_MS": "300", "STORM_META_ELECTION_MAX_MS": "700", "STORM_META_RPC_TIMEOUT_MS": "100"}))
	if err != nil || s.Heartbeat != 50*time.Millisecond || s.ElectionMax != 700*time.Millisecond {
		t.Fatalf("%+v %v", s, err)
	}
	_, err = meta.LoadSettings(envOf(map[string]string{"STORM_META_HEARTBEAT_MS": "abc", "STORM_META_READ_TIMEOUT_MS": "-5", "STORM_META_ELECTION_MIN_MS": "50"}))
	if err == nil {
		t.Fatal("debía fallar")
	}
	for _, want := range []string{"STORM_META_HEARTBEAT_MS", "STORM_META_READ_TIMEOUT_MS", "HEARTBEAT < ELECTION_MIN"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("el error debe mencionar %q (todos a la vez): %v", want, err)
		}
	}
	if _, err := meta.LoadSettings(envOf(map[string]string{"STORM_META_RPC_TIMEOUT_MS": "600"})); err == nil {
		t.Fatal("RPC_TIMEOUT >= ELECTION_MIN debe rechazarse")
	}
}
