package meta_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/John31415/storm/internal/clock"
	"github.com/John31415/storm/internal/httpx"
	"github.com/John31415/storm/internal/meta"
	"github.com/John31415/storm/internal/raft"
)

// Tests HTTP de PROTOCOLO §5 (rol worker). Se escribieron ANTES que los handlers.

type wh struct {
	*harness
	srv *meta.Server
	idx uint64
}

func newWH(t *testing.T, mut func(*meta.WorkerSettings)) *wh {
	st := meta.NewState()
	rep := &fakeReplica{state: st, status: raft.Status{ID: "n1", State: raft.Leader}}
	clk := clock.NewManual(T0)
	cfg := meta.DefaultWorkerSettings()
	if mut != nil {
		mut(&cfg)
	}
	srv := &meta.Server{Rep: rep, State: st, Self: "n1", Clock: clk, Log: quietLog(), Settings: cfg, Live: meta.NewLiveness(),
		Addrs: map[string]string{"n1": "10.0.0.1:7001", "n3": "10.0.0.3:7001"}}
	mux := http.NewServeMux()
	srv.Register(mux, httpx.NewAuthenticator("tc", "tw", "tn"))
	return &wh{harness: &harness{t: t, rep: rep, h: mux, clk: clk}, srv: srv, idx: 1000}
}

func (h *wh) w(method, path string, body any) resp { return h.do(method, path, "tw", body) }

func (h *wh) apply(cmd any) meta.Result {
	h.t.Helper()
	h.idx++
	return h.rep.state.Apply(h.idx, mustEncode(h.t, cmd)).(meta.Result)
}

func (h *wh) register(node, nonce string) int {
	h.t.Helper()
	r := h.w("POST", "/v1/workers/register", map[string]any{"node_id": node, "addr": node + ":7003", "cpus": 2, "slots": 1, "nonce": nonce})
	h.want(r, 200, "")
	return int(r.json()["incarnation"].(float64))
}

// dataset y job vía API pública; devuelve el id del job.
func (h *wh) job(id string) {
	h.t.Helper()
	if _, ok := h.rep.state.Dataset("d-1"); !ok {
		h.want(h.c("POST", "/v1/datasets", ds), 201, "")
	}
	h.want(h.c("POST", "/v1/jobs", map[string]any{"id": id, "dataset_id": "d-1", "algorithm": "linear_regression",
		"params": map[string]any{"target": "mpg"}}), 201, "")
}

func (h *wh) assign(job, node string, inc, from int) {
	h.t.Helper()
	if r := h.apply(meta.Assign{JobID: job, Worker: node, WorkerIncarnation: inc, FromAttempt: from, At: T0}); r.Err != nil {
		h.t.Fatalf("assign: %v", r.Err)
	}
}

func TestWorkerRoutesNeedWorkerRole(t *testing.T) {
	h := newWH(t, nil)
	body := map[string]any{"node_id": "n1", "addr": "a", "cpus": 2, "nonce": "x"}
	h.want(h.do("POST", "/v1/workers/register", "", body), 401, "unauthenticated")
	h.want(h.do("POST", "/v1/workers/register", "tc", body), 403, "forbidden")
	h.want(h.do("POST", "/v1/workers/register", "tn", body), 403, "forbidden")
	h.want(h.w("POST", "/v1/workers/register", body), 200, "")
	for _, p := range []string{"/v1/workers/heartbeat", "/v1/workers/claim", "/v1/jobs/j/started", "/v1/jobs/j/commit", "/v1/jobs/j/fail"} {
		h.want(h.do("POST", p, "tc", map[string]any{}), 403, "forbidden")
	}
}

func TestRegisterRoute(t *testing.T) {
	h := newWH(t, nil)
	r := h.w("POST", "/v1/workers/register", map[string]any{"node_id": "n1", "addr": "n1:7003", "cpus": 2, "slots": 1, "nonce": "a"})
	h.want(r, 200, "")
	j := r.json()
	if j["incarnation"].(float64) != 1 || j["heartbeat_ms"].(float64) != 1000 || j["lease_ms"].(float64) != 7000 {
		t.Fatalf("%s", r.Raw)
	}
	if got := h.register("n1", "a"); got != 1 { // el mismo nonce: la misma incarnation (F9)
		t.Fatalf("duplicado: %d", got)
	}
	if got := h.register("n1", "b"); got != 2 {
		t.Fatalf("re-registro: %d", got)
	}
	// El registro cuenta como un latido: el worker no nace «sospechoso».
	if _, ok := h.srv.Live.SeenAt("n1"); !ok {
		t.Fatal("register no renovó la liveness")
	}
	for _, bad := range []map[string]any{
		{"addr": "a", "cpus": 2, "nonce": "x"},                               // sin node_id
		{"node_id": "n1", "addr": "a", "cpus": 2},                            // sin nonce
		{"node_id": "n1", "addr": "a", "cpus": 0, "nonce": "x"},              // cpus inválidas
		{"node_id": "n1", "addr": "a", "cpus": 2, "slots": -1, "nonce": "x"}, // slots inválidos
	} {
		h.want(h.w("POST", "/v1/workers/register", bad), 422, "validation_error")
	}
	// slots omitido = 1
	h.want(h.w("POST", "/v1/workers/register", map[string]any{"node_id": "n2", "addr": "a", "cpus": 4, "nonce": "z"}), 200, "")
	if w, _ := h.rep.state.Worker("n2"); w.Slots != 1 {
		t.Fatalf("slots por defecto: %+v", w)
	}
}

func TestHeartbeatRenewsAndRevokes(t *testing.T) {
	h := newWH(t, nil)
	inc := h.register("n1", "a")
	h.job("j1")
	h.assign("j1", "n1", inc, 0)
	h.clk.Advance(3 * time.Second)

	r := h.w("POST", "/v1/workers/heartbeat", map[string]any{"node_id": "n1", "incarnation": inc,
		"running": []map[string]any{{"job_id": "j1", "attempt": 1}}})
	h.want(r, 200, "")
	if rv, ok := r.json()["revoke"].([]any); !ok || len(rv) != 0 {
		t.Fatalf("revoke debía ser [] (no null): %s", r.Raw)
	}
	if seen, _ := h.srv.Live.SeenAt("n1"); !seen.Equal(T0.Add(3 * time.Second)) {
		t.Fatalf("el latido no renovó la liveness: %v", seen)
	}
	// Lo que el estado no le atribuye se revoca: attempt equivocado, job inexistente.
	r = h.w("POST", "/v1/workers/heartbeat", map[string]any{"node_id": "n1", "incarnation": inc,
		"running": []map[string]any{{"job_id": "j1", "attempt": 9}, {"job_id": "nope", "attempt": 1}, {"job_id": "j1", "attempt": 1}}})
	h.want(r, 200, "")
	if rv := r.json()["revoke"].([]any); len(rv) != 2 {
		t.Fatalf("debía revocar 2: %s", r.Raw)
	}
	// Un job reasignado a otro worker se revoca al worker anterior.
	h.register("n2", "b")
	h.assign("j1", "n2", 1, 1)
	r = h.w("POST", "/v1/workers/heartbeat", map[string]any{"node_id": "n1", "incarnation": inc,
		"running": []map[string]any{{"job_id": "j1", "attempt": 1}}})
	if rv := r.json()["revoke"].([]any); len(rv) != 1 {
		t.Fatalf("el job reasignado debía revocarse: %s", r.Raw)
	}
}

func TestHeartbeatRejectsStaleAndDeadWorkers(t *testing.T) {
	h := newWH(t, nil)
	hb := func(node string, inc int) resp {
		return h.w("POST", "/v1/workers/heartbeat", map[string]any{"node_id": node, "incarnation": inc, "running": []any{}})
	}
	h.want(hb("n1", 1), 409, "stale_incarnation") // nunca registrado
	inc := h.register("n1", "a")
	h.want(hb("n1", inc), 200, "")
	h.register("n1", "b") // reinicio: incarnation 2
	h.want(hb("n1", inc), 409, "stale_incarnation")
	h.want(hb("n1", 2), 200, "")
	h.apply(meta.ExpireWorker{NodeID: "n1", Incarnation: 2, At: T0})
	h.want(hb("n1", 2), 409, "worker_not_alive")
	// Un latido rechazado NO renueva la liveness.
	h.clk.Advance(time.Minute)
	hb("n1", 2)
	if seen, _ := h.srv.Live.SeenAt("n1"); seen.Equal(h.clk.Now()) {
		t.Fatal("un latido de un worker muerto renovó la liveness")
	}
}

func TestClaimDeliversAssignmentsTheAgentDoesNotKnow(t *testing.T) {
	h := newWH(t, nil)
	inc := h.register("n1", "a")
	h.job("j1")
	claim := func(node string, inc int, running ...map[string]any) resp {
		return h.w("POST", "/v1/workers/claim", map[string]any{"node_id": node, "incarnation": inc, "free_slots": 1, "running": running})
	}
	h.want(claim("n1", inc), 204, "") // nada asignado aún
	h.assign("j1", "n1", inc, 0)
	r := claim("n1", inc)
	h.want(r, 200, "")
	as := r.json()["assignments"].([]any)
	if len(as) != 1 {
		t.Fatalf("%s", r.Raw)
	}
	a := as[0].(map[string]any)
	d := a["dataset"].(map[string]any)
	if a["job_id"] != "j1" || a["attempt"].(float64) != 1 || a["algorithm"] != "linear_regression" ||
		d["id"] != "d-1" || d["path"] != "auto-mpg/auto-mpg.csv" || d["format"] != "csv" ||
		a["params"].(map[string]any)["target"] != "mpg" || a["lease_expires_at"] == nil {
		t.Fatalf("asignación incompleta: %s", r.Raw)
	}
	// Idempotente: reclamar otra vez devuelve lo mismo mientras el agente no lo declare.
	h.want(claim("n1", inc), 200, "")
	// Si el agente ya lo conoce, no se le vuelve a entregar.
	h.want(claim("n1", inc, map[string]any{"job_id": "j1", "attempt": 1}), 204, "")
	// Un worker con identidad vieja recibe 409, no trabajo.
	h.register("n1", "b")
	h.want(claim("n1", inc), 409, "stale_incarnation")
}

// Un job RUNNING reasignado sigue RUNNING (no existe RUNNING→PENDING): claim debe
// entregarlo igualmente al worker nuevo.
func TestClaimDeliversReassignedRunningJob(t *testing.T) {
	h := newWH(t, nil)
	i1 := h.register("n1", "a")
	i2 := h.register("n2", "b")
	h.job("j1")
	h.assign("j1", "n1", i1, 0)
	h.want(h.w("POST", "/v1/jobs/j1/started", map[string]any{"node_id": "n1", "incarnation": i1, "attempt": 1}), 200, "")
	h.assign("j1", "n2", i2, 1)
	r := h.w("POST", "/v1/workers/claim", map[string]any{"node_id": "n2", "incarnation": i2, "free_slots": 1})
	h.want(r, 200, "")
	if a := r.json()["assignments"].([]any)[0].(map[string]any); a["attempt"].(float64) != 2 {
		t.Fatalf("%s", r.Raw)
	}
	if j, _ := h.rep.state.Job("j1"); j.Status != meta.StatusRunning {
		t.Fatalf("%+v", j)
	}
}

func TestJobLifecycleOverWorkerRoutes(t *testing.T) {
	h := newWH(t, nil)
	inc := h.register("n1", "a")
	h.job("j1")
	h.assign("j1", "n1", inc, 0)
	base := map[string]any{"node_id": "n1", "incarnation": inc, "attempt": 1}
	with := func(extra map[string]any) map[string]any {
		m := map[string]any{}
		for k, v := range base {
			m[k] = v
		}
		for k, v := range extra {
			m[k] = v
		}
		return m
	}
	startedAt := T0.Add(5 * time.Second).Format(time.RFC3339Nano)
	r := h.w("POST", "/v1/jobs/j1/started", with(map[string]any{"started_at": startedAt}))
	h.want(r, 200, "")
	if r.json()["started_at"] != startedAt || r.json()["status"] != "RUNNING" {
		t.Fatalf("started_at debe ser el del worker: %s", r.Raw)
	}
	h.want(h.w("POST", "/v1/jobs/j1/started", with(map[string]any{"started_at": startedAt})), 200, "") // idempotente
	if _, ok := h.srv.Live.SeenAt("n1"); !ok {
		t.Fatal("started debía renovar al worker")
	}

	art := map[string]any{"key": "models/j1/1/model.joblib", "checksum": "sha256:abc", "size": 123, "replicas": []string{"n1"}}
	finishedAt := T0.Add(40 * time.Second).Format(time.RFC3339Nano)
	commit := with(map[string]any{"finished_at": finishedAt, "artifact": art, "metrics": map[string]any{"r2": 0.79}})
	// zombi: la incarnation vieja no puede cerrar el job.
	zombie := with(map[string]any{"incarnation": inc + 5, "finished_at": finishedAt, "artifact": art})
	h.want(h.w("POST", "/v1/jobs/j1/commit", zombie), 409, "stale_incarnation")
	// attempt equivocado
	h.want(h.w("POST", "/v1/jobs/j1/commit", with(map[string]any{"attempt": 2, "artifact": art})), 409, "stale_attempt")
	r = h.w("POST", "/v1/jobs/j1/commit", commit)
	h.want(r, 200, "")
	if r.json()["status"] != "SUCCEEDED" || r.json()["finished_at"] != finishedAt || r.json()["model_id"] == nil {
		t.Fatalf("%s", r.Raw)
	}
	h.want(h.w("POST", "/v1/jobs/j1/commit", commit), 200, "") // reintento idempotente (F8)
	ms := jsonList(t, h.c("GET", "/v1/models", nil))
	if len(ms) != 1 || ms[0]["is_active"] != true {
		t.Fatalf("modelos: %v", ms)
	}
	h.want(h.w("POST", "/v1/jobs/nope/commit", commit), 404, "job_not_found")
}

func TestFailRouteAndValidation(t *testing.T) {
	h := newWH(t, nil)
	inc := h.register("n1", "a")
	h.job("j1")
	h.assign("j1", "n1", inc, 0)
	base := map[string]any{"node_id": "n1", "incarnation": inc, "attempt": 1}
	merge := func(extra map[string]any) map[string]any {
		m := map[string]any{}
		for k, v := range base {
			m[k] = v
		}
		for k, v := range extra {
			m[k] = v
		}
		return m
	}
	h.want(h.w("POST", "/v1/jobs/j1/fail", merge(map[string]any{"error_code": "inventado", "error": "x"})), 422, "invalid_command")
	h.want(h.w("POST", "/v1/jobs/j1/started", merge(map[string]any{"started_at": "ayer"})), 422, "validation_error")
	h.want(h.w("POST", "/v1/jobs/j1/commit", merge(map[string]any{"artifact": map[string]any{"key": ""}})), 422, "validation_error")
	r := h.w("POST", "/v1/jobs/j1/fail", merge(map[string]any{"error_code": "training_error", "error": "boom"}))
	h.want(r, 200, "")
	if r.json()["status"] != "FAILED" || r.json()["error_code"] != "training_error" {
		t.Fatalf("%s", r.Raw)
	}
	h.want(h.w("POST", "/v1/jobs/j1/fail", merge(map[string]any{"error_code": "training_error", "error": "boom"})), 200, "") // idempotente
}

func TestCreateJobRejectedWhenQueueIsFull(t *testing.T) {
	h := newWH(t, func(c *meta.WorkerSettings) { c.MaxQueue = 1 })
	h.want(h.c("POST", "/v1/datasets", ds), 201, "")
	job := func(id string) map[string]any {
		return map[string]any{"id": id, "dataset_id": "d-1", "algorithm": "linear_regression"}
	}
	h.want(h.c("POST", "/v1/jobs", job("a")), 201, "")
	h.want(h.c("POST", "/v1/jobs", job("b")), 503, "queue_full")
	h.want(h.c("POST", "/v1/jobs", job("a")), 200, "") // el reintento de un job admitido no consume cola
	if _, ok := h.rep.state.Job("b"); ok {
		t.Fatal("un job rechazado por cola llena se creó")
	}
}

func TestListWorkersFromState(t *testing.T) {
	h := newWH(t, nil)
	h.want(h.c("GET", "/v1/workers", nil), 200, "")
	if l := jsonList(t, h.c("GET", "/v1/workers", nil)); len(l) != 0 {
		t.Fatalf("%v", l)
	}
	h.register("n2", "b")
	h.register("n1", "a")
	l := jsonList(t, h.c("GET", "/v1/workers", nil))
	if len(l) != 2 || l[0]["hostname"] != "n1" || l[0]["status"] != "ALIVE" || l[0]["cpus_total"].(float64) != 2 {
		t.Fatalf("formato v1 (hostname, status, cpus_total) ordenado por node_id: %v", l)
	}
	h.apply(meta.ExpireWorker{NodeID: "n1", Incarnation: 1, At: T0})
	if d := jsonList(t, h.c("GET", "/v1/workers?status=DEAD", nil)); len(d) != 1 || d[0]["hostname"] != "n1" {
		t.Fatalf("%v", d)
	}
	if a := jsonList(t, h.c("GET", "/v1/workers?status=ALIVE", nil)); len(a) != 1 || a[0]["hostname"] != "n2" {
		t.Fatalf("%v", a)
	}
	h.want(h.c("GET", "/v1/workers?status=ZOMBI", nil), 422, "validation_error")
}

func TestWorkerRoutesMapRaftErrors(t *testing.T) {
	h := newWH(t, nil)
	h.rep.status = raft.Status{ID: "n1", State: raft.Follower, LeaderID: "n3"}
	h.rep.readErr = raft.ErrNotLeader
	r := h.w("POST", "/v1/workers/heartbeat", map[string]any{"node_id": "n1", "incarnation": 1})
	h.want(r, 503, "not_leader")
	if r.Header.Get("X-Storm-Leader") != "10.0.0.3:7001" {
		t.Fatalf("falta la pista de líder: %v", r.Header)
	}
	h.want(h.w("POST", "/v1/workers/claim", map[string]any{"node_id": "n1", "incarnation": 1}), 503, "not_leader")
	h.rep.proposeErr = raft.ErrLeadershipLost
	r = h.w("POST", "/v1/workers/register", map[string]any{"node_id": "n1", "addr": "a", "cpus": 2, "nonce": "x"})
	h.want(r, 503, "no_quorum")
	if r.json()["outcome"] != "unknown" {
		t.Fatalf("una escritura sin confirmar debe declarar resultado desconocido: %s", r.Raw)
	}
}
