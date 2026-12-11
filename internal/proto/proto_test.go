package proto

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

func roundtrip[T any](t *testing.T, in T) {
	t.Helper()
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var out T
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("no sobrevive al roundtrip:\n in: %+v\nout: %+v\njson: %s", in, out, b)
	}
}

func TestCommitRequestRoundtripKeepsProtocolFieldNames(t *testing.T) {
	req := CommitRequest{
		NodeID: "n2", Incarnation: 8, Attempt: 2,
		FinishedAt: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC),
		Artifact:   Artifact{Key: "models/j/2/model.joblib", Checksum: "sha256:ab", Size: 123, Replicas: []string{"n1", "n2", "n4"}},
		Metrics:    map[string]any{"accuracy": 0.95},
	}
	roundtrip(t, req)
	b, _ := json.Marshal(req)
	var raw map[string]any
	_ = json.Unmarshal(b, &raw)
	for _, k := range []string{"node_id", "incarnation", "attempt", "finished_at", "artifact", "metrics"} {
		if _, ok := raw[k]; !ok {
			t.Errorf("falta el campo %q del PROTOCOLO §5.5", k)
		}
	}
}

func TestAssignmentEmbedsRefFlat(t *testing.T) {
	a := Assignment{Ref: Ref{JobID: "j", Attempt: 3}, Algorithm: "mlp", Params: map[string]any{"target": "label"},
		LeaseExpiresAt: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}
	roundtrip(t, a)
	b, _ := json.Marshal(a)
	var raw map[string]any
	_ = json.Unmarshal(b, &raw)
	if raw["job_id"] != "j" || raw["attempt"] != float64(3) {
		t.Fatalf("job_id y attempt deben ir al nivel superior (PROTOCOLO §5.3): %s", b)
	}
}

func TestOtherMessagesRoundtrip(t *testing.T) {
	roundtrip(t, RegisterResponse{Incarnation: 8, HeartbeatMS: 500, LeaseMS: 3000})
	roundtrip(t, HeartbeatRequest{NodeID: "n1", Incarnation: 1, Running: []Ref{{"j", 1}}})
	roundtrip(t, FailRequest{NodeID: "n1", Incarnation: 1, Attempt: 1, ErrorCode: JobErrTraining, Error: "x",
		FinishedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)})
	roundtrip(t, RunnerOutput{OK: false, ErrorCode: JobErrRunnerCrashed, Error: "boom"})
}

func TestJobErrorCodesMatchPython(t *testing.T) {
	want := map[string]string{
		JobErrTraining: "training_error", JobErrDatasetUnavail: "dataset_unavailable",
		JobErrArtifactUpload: "artifact_upload_failed", JobErrRunnerCrashed: "runner_crashed",
		JobErrWorkerLost: "worker_lost", JobErrMaxAttempts: "max_attempts_exceeded",
	}
	for got, w := range want {
		if got != w {
			t.Errorf("%q != %q", got, w)
		}
	}
}
