package logx

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func decode(t *testing.T, buf *bytes.Buffer) map[string]any {
	t.Helper()
	var m map[string]any
	line := strings.TrimSpace(strings.Split(buf.String(), "\n")[0])
	if err := json.Unmarshal([]byte(line), &m); err != nil {
		t.Fatalf("no es JSON: %q (%v)", line, err)
	}
	return m
}

func TestLineIsJSONWithMandatoryFields(t *testing.T) {
	var buf bytes.Buffer
	New(&buf, "info", "n2", "meta").Info("elected", KeyTerm, 7, KeyJobID, "j-1", KeyAttempt, 2)
	m := decode(t, &buf)
	for k, want := range map[string]any{
		"event": "elected", "node_id": "n2", "component": "meta",
		"term": float64(7), "job_id": "j-1", "attempt": float64(2),
	} {
		if m[k] != want {
			t.Errorf("%s = %v, quería %v", k, m[k], want)
		}
	}
	if ts, _ := m["ts"].(string); !strings.HasSuffix(ts, "Z") {
		t.Errorf("ts debe estar en UTC: %v", m["ts"])
	}
}

func TestLevelFiltersAndInvalidLevelFallsBackToInfo(t *testing.T) {
	var buf bytes.Buffer
	l := New(&buf, "warn", "n1", "store")
	l.Info("ruido")
	if buf.Len() != 0 {
		t.Fatal("info no debe salir con nivel warn")
	}
	buf.Reset()
	New(&buf, "no-es-un-nivel", "n1", "store").Info("visible")
	if buf.Len() == 0 {
		t.Fatal("nivel inválido debe comportarse como info")
	}
}

func TestContextRoundtrip(t *testing.T) {
	var buf bytes.Buffer
	l := New(&buf, "info", "n1", "worker").With(KeyRequestID, "req-1")
	From(WithLogger(context.Background(), l)).Info("x")
	if decode(t, &buf)["request_id"] != "req-1" {
		t.Fatal("el logger del contexto debe conservar request_id")
	}
}
