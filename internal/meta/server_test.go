package meta_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/John31415/storm/internal/clock"
	"github.com/John31415/storm/internal/httpx"
	"github.com/John31415/storm/internal/meta"
	"github.com/John31415/storm/internal/raft"
)

// fakeReplica es una réplica de un solo nodo que aplica directamente a su State y
// permite inyectar los errores de Raft, para probar el mapeo HTTP de forma determinista.
type fakeReplica struct {
	mu         sync.Mutex
	state      *meta.State
	idx        uint64
	proposeErr error
	readErr    error
	status     raft.Status
}

func (f *fakeReplica) Propose(ctx context.Context, data []byte) (any, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.proposeErr != nil {
		return nil, f.proposeErr
	}
	f.idx++
	return f.state.Apply(f.idx, data), nil
}

func (f *fakeReplica) Read(ctx context.Context, fn func()) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.readErr != nil {
		return f.readErr
	}
	fn()
	return nil
}

func (f *fakeReplica) ReadStale(fn func()) { f.mu.Lock(); defer f.mu.Unlock(); fn() }
func (f *fakeReplica) Status() raft.Status { f.mu.Lock(); defer f.mu.Unlock(); return f.status }

type harness struct {
	t   *testing.T
	rep *fakeReplica
	h   http.Handler
	clk *clock.Manual
}

func newHarness(t *testing.T) *harness {
	st := meta.NewState()
	rep := &fakeReplica{state: st, status: raft.Status{ID: "n1", State: raft.Follower}}
	clk := clock.NewManual(T0)
	srv := &meta.Server{Rep: rep, State: st, Self: "n1", Clock: clk, Log: quietLog(),
		Addrs: map[string]string{"n1": "10.0.0.1:7001", "n3": "10.0.0.3:7001"}}
	mux := http.NewServeMux()
	srv.Register(mux, httpx.NewAuthenticator("tc", "tw", "tn"))
	return &harness{t: t, rep: rep, h: mux, clk: clk}
}

type resp struct {
	Status int
	Header http.Header
	Raw    []byte
}

func (r resp) json() map[string]any {
	var m map[string]any
	_ = json.Unmarshal(r.Raw, &m)
	return m
}

func (h *harness) do(method, path, token string, body any) resp {
	h.t.Helper()
	var rd *bytes.Reader
	switch b := body.(type) {
	case nil:
		rd = bytes.NewReader(nil)
	case string:
		rd = bytes.NewReader([]byte(b))
	default:
		raw, _ := json.Marshal(b)
		rd = bytes.NewReader(raw)
	}
	req := httptest.NewRequest(method, path, rd)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.h.ServeHTTP(rec, req)
	return resp{rec.Code, rec.Header(), rec.Body.Bytes()}
}

func (h *harness) c(method, path string, body any) resp { return h.do(method, path, "tc", body) }

func (h *harness) want(r resp, status int, code string) {
	h.t.Helper()
	if r.Status != status || (code != "" && r.json()["error"] != code) {
		h.t.Fatalf("esperaba %d %q, llegó %d %s", status, code, r.Status, r.Raw)
	}
}

var ds = map[string]any{"id": "d-1", "name": "auto-mpg", "path": "auto-mpg/auto-mpg.csv", "format": "csv", "size_bytes": 18000}

func TestAuthIsRequiredWithClientRole(t *testing.T) {
	h := newHarness(t)
	h.want(h.do("GET", "/v1/jobs", "", nil), 401, "unauthenticated")
	h.want(h.do("GET", "/v1/jobs", "mala", nil), 401, "unauthenticated")
	h.want(h.do("GET", "/v1/jobs", "tw", nil), 403, "forbidden")
	h.want(h.do("POST", "/v1/jobs", "tn", map[string]any{}), 403, "forbidden")
	h.want(h.c("GET", "/v1/jobs", nil), 200, "")
}

func TestDatasetAndJobContractOverHTTP(t *testing.T) {
	h := newHarness(t)
	h.clk.Advance(time.Hour)
	r := h.c("POST", "/v1/datasets", ds)
	h.want(r, 201, "")
	if got := r.json()["created_at"].(string); got != T0.Add(time.Hour).Format(time.RFC3339Nano) {
		t.Fatalf("created_at debe venir del reloj del servidor: %s", got)
	}
	h.want(h.c("POST", "/v1/datasets", ds), 200, "") // mismo id y cuerpo: idempotente
	other := map[string]any{"id": "d-2", "name": "auto-mpg", "path": "x", "format": "csv", "size_bytes": 1}
	h.want(h.c("POST", "/v1/datasets", other), 409, "dataset_already_exists")
	h.want(h.c("GET", "/v1/datasets/d-1", nil), 200, "")
	h.want(h.c("GET", "/v1/datasets/nope", nil), 404, "dataset_not_found")
	if n := len(jsonList(t, h.c("GET", "/v1/datasets", nil))); n != 1 {
		t.Fatalf("datasets listados: %d", n)
	}

	job := map[string]any{"id": "j-1", "dataset_id": "d-1", "algorithm": "mlp", "params": map[string]any{"epochs": 10}}
	r = h.c("POST", "/v1/jobs", job)
	h.want(r, 201, "")
	j := r.json()
	for _, k := range []string{"id", "dataset_id", "algorithm", "params", "status", "created_at", "started_at", "finished_at",
		"error", "metrics", "model_id", "attempt", "worker", "error_code"} { // PROTOCOLO §4.2
		if _, ok := j[k]; !ok {
			t.Errorf("falta el campo %q en el job", k)
		}
	}
	if j["status"] != "PENDING" || j["attempt"] != float64(0) || j["worker"] != nil || j["started_at"] != nil {
		t.Fatalf("job nuevo: %v", j)
	}
	h.want(h.c("POST", "/v1/jobs", job), 200, "") // reintento: el mismo job (D2)
	job["algorithm"] = "kmeans"
	h.want(h.c("POST", "/v1/jobs", job), 409, "job_id_conflict")
	h.want(h.c("POST", "/v1/jobs", map[string]any{"id": "j-9", "dataset_id": "nope", "algorithm": "mlp"}), 404, "dataset_not_found")
	h.want(h.c("GET", "/v1/jobs/j-1", nil), 200, "")
	h.want(h.c("GET", "/v1/jobs/nope", nil), 404, "job_not_found")
	if n := len(jsonList(t, h.c("GET", "/v1/jobs", nil))); n != 1 {
		t.Fatalf("jobs listados: %d", n)
	}
}

func jsonList(t *testing.T, r resp) []map[string]any {
	t.Helper()
	var out []map[string]any
	if err := json.Unmarshal(r.Raw, &out); err != nil || out == nil {
		t.Fatalf("se esperaba un array JSON: %s", r.Raw)
	}
	return out
}

func TestRequestValidation(t *testing.T) {
	h := newHarness(t)
	for name, body := range map[string]any{
		"no es JSON":            "esto no es json",
		"dataset sin nombre":    map[string]any{"id": "d", "path": "p", "format": "csv"},
		"tamaño negativo":       map[string]any{"id": "d", "name": "n", "path": "p", "format": "csv", "size_bytes": -1},
		"campo demasiado largo": map[string]any{"id": "d", "name": strings.Repeat("x", 300), "path": "p", "format": "csv"},
	} {
		h.want(h.c("POST", "/v1/datasets", body), 422, "validation_error")
		_ = name
	}
	h.want(h.c("POST", "/v1/jobs", map[string]any{"id": "j"}), 422, "validation_error")
	h.want(h.c("POST", "/v1/jobs", "{"), 422, "validation_error")
	if len(h.rep.state.Jobs()) != 0 || len(h.rep.state.Datasets()) != 0 {
		t.Fatal("una petición inválida llegó a la máquina de estados")
	}
}

func TestModelsListActivateAndEmptyArrays(t *testing.T) {
	h := newHarness(t)
	if l := jsonList(t, h.c("GET", "/v1/models", nil)); len(l) != 0 {
		t.Fatal("lista de modelos vacía debe ser []")
	}
	h.want(h.c("POST", "/v1/datasets", ds), 201, "")
	h.rep.state.Apply(99, mustEncode(t, meta.Register{NodeID: "n1", Addr: "n1:7003", CPUs: 2, Slots: 1, Nonce: "n1-a", At: T0}))
	for _, id := range []string{"a", "b"} {
		h.want(h.c("POST", "/v1/jobs", map[string]any{"id": id, "dataset_id": "d-1", "algorithm": "linear_regression"}), 201, "")
		h.rep.state.Apply(100, mustEncode(t, meta.Assign{JobID: id, Worker: "n1", WorkerIncarnation: 1, FromAttempt: 0, At: T0}))
		h.rep.state.Apply(101, mustEncode(t, meta.Started{JobID: id, Attempt: 1, NodeID: "n1", Incarnation: 1, At: T0}))
		h.rep.state.Apply(102, mustEncode(t, meta.Commit{JobID: id, Attempt: 1, NodeID: "n1", Incarnation: 1, Artifact: art("k-" + id), Metrics: map[string]any{"r2": 0.8}, At: T0}))
	}
	ms := jsonList(t, h.c("GET", "/v1/models?name=auto-mpg-linear_regression", nil))
	if len(ms) != 2 || ms[0]["is_active"] != false || ms[1]["is_active"] != true || ms[1]["version"] != float64(2) {
		t.Fatalf("modelos: %v", ms)
	}
	if l := jsonList(t, h.c("GET", "/v1/models?name=otro", nil)); len(l) != 0 {
		t.Fatal("el filtro por nombre no coincide con nada")
	}
	first := ms[0]["id"].(string)
	r := h.c("POST", "/v1/models/"+first+"/activate", nil)
	h.want(r, 200, "")
	if r.json()["is_active"] != true {
		t.Fatalf("rollback: %s", r.Raw)
	}
	h.want(h.c("POST", "/v1/models/nope/activate", nil), 404, "model_not_found")
	h.want(h.c("GET", "/v1/models/"+first, nil), 200, "")
	h.want(h.c("GET", "/v1/models/nope", nil), 404, "model_not_found")
}

func TestWorkersEndpointIsAnEmptyListWhenNoWorkerRegistered(t *testing.T) {
	h := newHarness(t)
	if l := jsonList(t, h.c("GET", "/v1/workers?status=ALIVE", nil)); len(l) != 0 {
		t.Fatal("no hay workers registrados")
	}
	h.want(h.c("GET", "/v1/workers?status=ZOMBIE", nil), 422, "validation_error")
}

func TestNotLeaderCarriesLeaderHintOnWritesAndReads(t *testing.T) {
	h := newHarness(t)
	h.rep.proposeErr, h.rep.readErr = raft.ErrNotLeader, raft.ErrNotLeader
	h.rep.status.LeaderID = "n3"
	for _, r := range []resp{h.c("POST", "/v1/datasets", ds), h.c("GET", "/v1/jobs", nil), h.c("POST", "/v1/models/x/activate", nil)} {
		h.want(r, 503, "not_leader")
		leader := r.json()["leader"].(map[string]any)
		if leader["node_id"] != "n3" || leader["addr"] != "10.0.0.3:7001" || r.Header.Get("X-Storm-Leader") != "10.0.0.3:7001" {
			t.Fatalf("pista de líder: %s %v", r.Raw, r.Header)
		}
	}
	h.rep.status.LeaderID = "" // sin líder conocido: pista nula, sin cabecera
	r := h.c("GET", "/v1/jobs", nil)
	h.want(r, 503, "not_leader")
	if r.json()["leader"] != nil || r.Header.Get("X-Storm-Leader") != "" {
		t.Fatalf("sin líder conocido la pista debe ser nula: %s", r.Raw)
	}
	h.rep.status.LeaderID = "n9" // un id que no está en la lista: no se inventa una dirección
	if r := h.c("GET", "/v1/jobs", nil); r.json()["leader"] != nil {
		t.Fatal("no se puede dar una pista sin dirección conocida")
	}
}

// RAFT.md §11: una escritura sin confirmar puede haberse aplicado, y la respuesta lo dice.
func TestUnknownOutcomeIsDeclaredOnlyForWrites(t *testing.T) {
	h := newHarness(t)
	for _, err := range []error{raft.ErrTimeout, raft.ErrLeadershipLost, context.DeadlineExceeded} {
		h.rep.proposeErr = err
		r := h.c("POST", "/v1/jobs", map[string]any{"id": "j", "dataset_id": "d", "algorithm": "mlp"})
		h.want(r, 503, "no_quorum")
		if r.json()["outcome"] != "unknown" {
			t.Fatalf("%v: debía declarar resultado desconocido: %s", err, r.Raw)
		}
	}
	h.rep.readErr = raft.ErrTimeout
	r := h.c("GET", "/v1/jobs", nil)
	h.want(r, 503, "no_quorum")
	if _, has := r.json()["outcome"]; has {
		t.Fatal("una lectura no tiene «resultado desconocido»")
	}
	h.rep.readErr = raft.ErrNotReady
	h.want(h.c("GET", "/v1/jobs", nil), 503, "no_quorum")
}

func TestOtherRaftErrorsMapToTheirCodes(t *testing.T) {
	h := newHarness(t)
	h.rep.proposeErr = raft.ErrTooLarge
	h.want(h.c("POST", "/v1/datasets", ds), 413, "command_too_large")
	h.rep.proposeErr = raft.ErrHalted
	h.want(h.c("POST", "/v1/datasets", ds), 503, "node_unavailable")
	h.rep.proposeErr = errors.New("algo imprevisto")
	h.want(h.c("POST", "/v1/datasets", ds), 500, "internal_error")
}

func TestStaleReadsAreMarkedAndSkipReadIndex(t *testing.T) {
	h := newHarness(t)
	h.want(h.c("POST", "/v1/datasets", ds), 201, "")
	h.rep.readErr = raft.ErrNotLeader // una lectura linealizable fallaría
	r := h.c("GET", "/v1/datasets/d-1?consistency=stale", nil)
	h.want(r, 200, "")
	if r.Header.Get("X-Storm-Consistency") != "stale" {
		t.Fatal("la lectura obsoleta debe marcarse")
	}
	h.want(h.c("GET", "/v1/datasets/d-1", nil), 503, "not_leader")
}

func mustEncode(t *testing.T, cmd any) []byte {
	t.Helper()
	b, err := meta.Encode(cmd)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestStatusIsLocalDiagnosticNotLinearizable(t *testing.T) {
	h := newHarness(t)
	h.rep.readErr, h.rep.proposeErr = raft.ErrNotLeader, raft.ErrNotLeader // no debe usarlos
	h.rep.status = raft.Status{ID: "n1", State: raft.Follower, Term: 7, LeaderID: "n3", CommitIndex: 5, LastApplied: 5, LastIndex: 6}
	r := h.c("GET", "/v1/status", nil)
	h.want(r, 200, "")
	j := r.json()
	leader := j["leader"].(map[string]any)
	if j["node_id"] != "n1" || j["role"] != "follower" || j["term"] != float64(7) || leader["node_id"] != "n3" ||
		j["commit_index"] != float64(5) || j["last_index"] != float64(6) || j["consistency"] != "local" {
		t.Fatalf("estado: %s", r.Raw)
	}
	h.rep.status = raft.Status{ID: "n1", State: raft.Leader, Term: 8, LeaderID: "n1"}
	if h.c("GET", "/v1/status", nil).json()["role"] != "leader" {
		t.Fatal("rol de líder")
	}
	h.rep.status.LeaderID = ""
	if h.c("GET", "/v1/status", nil).json()["leader"] != nil {
		t.Fatal("sin líder conocido, leader debe ser null")
	}
	h.want(h.do("GET", "/v1/status", "", nil), 401, "unauthenticated")
}
