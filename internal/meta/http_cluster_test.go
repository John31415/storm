package meta_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"math/rand"
	"net"
	"net/http"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/John31415/storm/internal/clock"
	"github.com/John31415/storm/internal/httpx"
	"github.com/John31415/storm/internal/meta"
	"github.com/John31415/storm/internal/raft"
	"github.com/John31415/storm/internal/raft/raftnet"
)

// Clúster REAL en un proceso: 5 réplicas con net/http, reloj real, WAL en ficheros y
// el mismo cableado que cmd/meta. Los tiempos son los de RAFT.md §6 reducidos (para que
// el test dure segundos). No es determinista: las esperas son generosas y por sondeo.

var testSettings = meta.Settings{
	Heartbeat: 20 * time.Millisecond, ElectionMin: 250 * time.Millisecond, ElectionMax: 500 * time.Millisecond,
	RPCTimeout: 100 * time.Millisecond, ProposeTimeout: 1500 * time.Millisecond, ReadTimeout: 1500 * time.Millisecond,
}

type liveNode struct {
	id    string
	node  *raft.Node
	st    *raft.FileStorage
	tr    *raftnet.Transport
	srv   *http.Server
	state *meta.State
}

type httpCluster struct {
	t     *testing.T
	ids   []string
	addrs map[string]string
	dir   string
	nodes map[string]*liveNode
	lns   map[string]net.Listener
}

func newHTTPCluster(t *testing.T, n int) *httpCluster {
	t.Helper()
	c := &httpCluster{t: t, addrs: map[string]string{}, dir: t.TempDir(), nodes: map[string]*liveNode{}, lns: map[string]net.Listener{}}
	for i := 1; i <= n; i++ {
		id := fmt.Sprintf("n%d", i)
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		c.ids, c.addrs[id], c.lns[id] = append(c.ids, id), ln.Addr().String(), ln
	}
	for _, id := range c.ids {
		c.start(id)
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.stop(id)
		}
	})
	return c
}

func (c *httpCluster) start(id string) {
	c.t.Helper()
	ln := c.lns[id]
	if ln == nil { // reinicio: misma dirección que antes
		var err error
		for i := 0; i < 50; i++ {
			if ln, err = net.Listen("tcp", c.addrs[id]); err == nil {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if err != nil {
			c.t.Fatalf("no se pudo reocupar %s: %v", c.addrs[id], err)
		}
	}
	delete(c.lns, id)
	st, err := raft.OpenFileStorage(filepath.Join(c.dir, id), id, c.ids, nil)
	if err != nil {
		c.t.Fatalf("WAL de %s: %v", id, err)
	}
	h := fnv.New64a()
	h.Write([]byte(id))
	rnd := rand.New(rand.NewSource(int64(h.Sum64()) ^ time.Now().UnixNano()))
	cfg := raft.DefaultConfig(id, c.ids, rnd)
	testSettings.Apply(&cfg)
	state := meta.NewState()
	tr := raftnet.NewTransport(id, c.addrs, "tn", testSettings.RPCTimeout, quietLog())
	node, err := raft.New(cfg, st, tr, state, clock.Real{}, quietLog())
	if err != nil {
		c.t.Fatal(err)
	}
	auth := httpx.NewAuthenticator("tc", "tw", "tn")
	mux := http.NewServeMux()
	mux.Handle("POST "+raftnet.Path, auth.Require(httpx.RoleNode)(raftnet.Handler(id, c.addrs,
		func(from string, m raft.Message) { node.Step(from, m) }, quietLog())))
	(&meta.Server{Rep: meta.RaftReplica{Node: node}, State: state, Self: id, Addrs: c.addrs, Clock: clock.Real{}, Log: quietLog()}).Register(mux, auth)
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	node.Start()
	c.nodes[id] = &liveNode{id: id, node: node, st: st, tr: tr, srv: srv, state: state}
}

func (c *httpCluster) stop(id string) {
	n := c.nodes[id]
	if n == nil {
		return
	}
	n.srv.Close() // cierra el listener y las conexiones: el nodo "desaparece" de la red
	n.node.Stop()
	n.tr.Close()
	n.st.Close()
	delete(c.nodes, id)
}

func (c *httpCluster) live() []string {
	var out []string
	for _, id := range c.ids {
		if c.nodes[id] != nil {
			out = append(out, id)
		}
	}
	return out
}

// leader devuelve el líder vivo de mayor mandato, o "".
func (c *httpCluster) leader() string {
	best, bt := "", uint64(0)
	for _, id := range c.live() {
		if st := c.nodes[id].node.Status(); st.State == raft.Leader && st.Term >= bt {
			best, bt = id, st.Term
		}
	}
	return best
}

func (c *httpCluster) waitLeader(d time.Duration) string {
	c.t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if l := c.leader(); l != "" {
			// espera a que pueda servir lecturas (su no-op confirmado)
			rr, err := c.rawTo(l, "GET", "/v1/jobs", nil)
			if err == nil && rr.status == 200 {
				return l
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatalf("sin líder en %v (vivos: %v)", d, c.live())
	return ""
}

type httpResp struct {
	status int
	body   []byte
	header http.Header
}

func (r httpResp) json() map[string]any {
	var m map[string]any
	_ = json.Unmarshal(r.body, &m)
	return m
}

var httpc = &http.Client{Timeout: 3 * time.Second}

func (c *httpCluster) rawTo(id, method, path string, body any) (httpResp, error) {
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, "http://"+c.addrs[id]+path, rd)
	req.Header.Set("Authorization", "Bearer tc")
	resp, err := httpc.Do(req)
	if err != nil {
		return httpResp{}, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return httpResp{resp.StatusCode, b, resp.Header}, nil
}

// retry se comporta como el cliente del Bloque 5: sigue la pista de líder, prueba el
// siguiente endpoint ante error de conexión y reintenta el MISMO cuerpo ante no_quorum,
// hasta que haya una respuesta definitiva.
func (c *httpCluster) retry(method, path string, body any, d time.Duration) httpResp {
	c.t.Helper()
	deadline := time.Now().Add(d)
	target, i := c.live()[0], 0
	for time.Now().Before(deadline) {
		r, err := c.rawTo(target, method, path, body)
		switch {
		case err != nil: // conexión rechazada o agotada: siguiente endpoint
		case r.status == 503 && r.json()["error"] == "not_leader":
			if l, ok := r.json()["leader"].(map[string]any); ok {
				for id, a := range c.addrs {
					if a == l["addr"] {
						target = id
					}
				}
				time.Sleep(5 * time.Millisecond)
				continue
			}
		case r.status == 503: // no_quorum, node_unavailable: reintentar
		default:
			return r
		}
		i++
		ids := c.ids
		target = ids[i%len(ids)]
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("%s %s sin respuesta definitiva en %v", method, path, d)
	return httpResp{}
}

func (c *httpCluster) jobIDs(id string, stale bool) ([]string, error) {
	path := "/v1/jobs"
	if stale {
		path += "?consistency=stale"
	}
	r, err := c.rawTo(id, "GET", path, nil)
	if err != nil || r.status != 200 {
		return nil, fmt.Errorf("status=%d err=%v", r.status, err)
	}
	var jobs []map[string]any
	_ = json.Unmarshal(r.body, &jobs)
	var out []string
	for _, j := range jobs {
		out = append(out, j["id"].(string))
	}
	sort.Strings(out)
	return out, nil
}

func (c *httpCluster) mustHaveJobs(want []string, d time.Duration) {
	c.t.Helper()
	sort.Strings(want)
	var got []string
	var err error
	for deadline := time.Now().Add(d); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if l := c.leader(); l != "" {
			if got, err = c.jobIDs(l, false); err == nil && fmt.Sprint(got) == fmt.Sprint(want) {
				return
			}
		}
	}
	c.t.Fatalf("jobs esperados %v, hay %v (err=%v)", want, got, err)
}

func jobBody(id string) map[string]any {
	return map[string]any{"id": id, "dataset_id": "d-1", "algorithm": "mlp", "params": map[string]any{"epochs": 5}}
}

func TestHTTPClusterRedirectsToLeaderAndIsIdempotent(t *testing.T) {
	c := newHTTPCluster(t, 5)
	l := c.waitLeader(15 * time.Second)
	var follower string
	for _, id := range c.ids {
		if id != l {
			follower = id
			break
		}
	}
	// /v1/status: exactamente un líder y todos de acuerdo (vista local de cada réplica).
	roles := map[string]int{}
	for _, id := range c.ids {
		st, err := c.rawTo(id, "GET", "/v1/status", nil)
		if err != nil || st.status != 200 {
			t.Fatalf("status de %s: %v %d", id, err, st.status)
		}
		roles[st.json()["role"].(string)]++
	}
	if roles["leader"] != 1 || roles["follower"] != 4 {
		t.Fatalf("roles: %v", roles)
	}
	// Un seguidor rechaza la escritura y señala al líder.
	r, err := c.rawTo(follower, "POST", "/v1/datasets", ds)
	if err != nil || r.status != 503 || r.json()["error"] != "not_leader" {
		t.Fatalf("seguidor: %v %d %s", err, r.status, r.body)
	}
	hint, _ := r.json()["leader"].(map[string]any)
	if hint == nil || hint["addr"] != c.addrs[l] || r.header.Get("X-Storm-Leader") != c.addrs[l] {
		t.Fatalf("la pista debía señalar a %s (%s): %s", l, c.addrs[l], r.body)
	}
	// Una lectura linealizable en un seguidor también se rechaza; una obsoleta, no.
	if rr, _ := c.rawTo(follower, "GET", "/v1/datasets", nil); rr.status != 503 {
		t.Fatalf("lectura linealizable en un seguidor: %d", rr.status)
	}
	// En el líder: crear, repetir (200), conflicto (409).
	if r, _ = c.rawTo(l, "POST", "/v1/datasets", ds); r.status != 201 {
		t.Fatalf("crear dataset: %d %s", r.status, r.body)
	}
	if r, _ = c.rawTo(l, "POST", "/v1/datasets", ds); r.status != 200 {
		t.Fatalf("repetir dataset debía dar 200: %d %s", r.status, r.body)
	}
	if r, _ = c.rawTo(l, "POST", "/v1/jobs", jobBody("j-1")); r.status != 201 {
		t.Fatalf("crear job: %d %s", r.status, r.body)
	}
	if r, _ = c.rawTo(l, "POST", "/v1/jobs", jobBody("j-1")); r.status != 200 {
		t.Fatalf("repetir job debía dar 200: %d", r.status)
	}
	bad := jobBody("j-1")
	bad["algorithm"] = "kmeans"
	if r, _ = c.rawTo(l, "POST", "/v1/jobs", bad); r.status != 409 || r.json()["error"] != "job_id_conflict" {
		t.Fatalf("cuerpo distinto: %d %s", r.status, r.body)
	}
	// El seguidor converge (lectura obsoleta, marcada como tal).
	deadline := time.Now().Add(5 * time.Second)
	for {
		if got, err := c.jobIDs(follower, true); err == nil && len(got) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("el seguidor no recibió el job por replicación")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if rr, _ := c.rawTo(follower, "GET", "/v1/jobs?consistency=stale", nil); rr.header.Get("X-Storm-Consistency") != "stale" {
		t.Fatal("falta la marca de lectura obsoleta")
	}
}

// Dos fallos simultáneos, entre ellos el líder: el servicio sigue, no se pierde ni se
// duplica nada, y las réplicas reiniciadas se ponen al día desde su WAL.
func TestHTTPClusterSurvivesTwoFailuresIncludingTheLeader(t *testing.T) {
	c := newHTTPCluster(t, 5)
	l := c.waitLeader(15 * time.Second)
	if r := c.retry("POST", "/v1/datasets", ds, 10*time.Second); r.status != 201 {
		t.Fatalf("dataset: %d %s", r.status, r.body)
	}
	want := []string{"j-0", "j-1", "j-2"}
	for _, id := range want {
		if r := c.retry("POST", "/v1/jobs", jobBody(id), 10*time.Second); r.status != 201 {
			t.Fatalf("%s: %d %s", id, r.status, r.body)
		}
	}
	// Caen a la vez el líder y otra réplica.
	var other string
	for _, id := range c.ids {
		if id != l {
			other = id
			break
		}
	}
	t0 := time.Now()
	c.stop(l)
	c.stop(other)
	for i := 3; i < 8; i++ {
		id := fmt.Sprintf("j-%d", i)
		r := c.retry("POST", "/v1/jobs", jobBody(id), 15*time.Second)
		if r.status != 201 && r.status != 200 {
			t.Fatalf("%s con 3 de 5 réplicas: %d %s", id, r.status, r.body)
		}
		want = append(want, id)
		if i == 3 {
			t.Logf("primera escritura aceptada %v después de caer el líder y otra réplica", time.Since(t0).Round(time.Millisecond))
		}
	}
	c.mustHaveJobs(want, 10*time.Second)

	// Vuelven las dos réplicas: reabren su WAL, reaplican el log y alcanzan a las demás.
	c.start(l)
	c.start(other)
	for _, id := range []string{l, other} {
		var got []string
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			if got, _ = c.jobIDs(id, true); fmt.Sprint(got) == fmt.Sprint(want) {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("%s no se puso al día tras reiniciar: %v, esperaba %v", id, got, want)
		}
	}
}

// Sin mayoría no se confirma nada; al volver la mayoría, lo ya confirmado sigue ahí.
func TestHTTPClusterWithoutQuorumRejectsWritesAndRecovers(t *testing.T) {
	c := newHTTPCluster(t, 5)
	c.waitLeader(15 * time.Second)
	if r := c.retry("POST", "/v1/datasets", ds, 10*time.Second); r.status != 201 {
		t.Fatalf("dataset: %d", r.status)
	}
	if r := c.retry("POST", "/v1/jobs", jobBody("antes"), 10*time.Second); r.status != 201 {
		t.Fatalf("job: %d", r.status)
	}
	killed := c.live()[:3]
	for _, id := range killed {
		c.stop(id)
	}
	// Las 2 réplicas vivas no pueden confirmar escrituras ni servir lecturas linealizables.
	// Cada intento usa un id propio para poder seguir su suerte después (RAFT.md §11):
	//   - 503 not_leader: NO se propuso nada, jamás puede aparecer;
	//   - 503 no_quorum con outcome=unknown: se propuso y no se confirmó; PUEDE aparecer.
	rejected, unknown := map[string]bool{}, map[string]bool{}
	attempt := 0
	end := time.Now().Add(3 * time.Second)
	for time.Now().Before(end) {
		for _, id := range c.live() {
			attempt++
			jid := fmt.Sprintf("sm-%s-%d", id, attempt)
			r, err := c.rawTo(id, "POST", "/v1/jobs", jobBody(jid))
			switch {
			case err != nil:
				unknown[jid] = true // el cliente no sabe qué pasó
			case r.status/100 == 2:
				t.Fatalf("%s confirmó una escritura con solo 2 de 5 réplicas: %d %s", id, r.status, r.body)
			case r.json()["error"] == "not_leader":
				rejected[jid] = true
			case r.json()["error"] == "no_quorum" && r.json()["outcome"] == "unknown":
				unknown[jid] = true
			default:
				t.Fatalf("respuesta inesperada sin mayoría: %d %s", r.status, r.body)
			}
			if r, err := c.rawTo(id, "GET", "/v1/jobs", nil); err == nil && r.status == 200 {
				t.Fatalf("%s sirvió una lectura linealizable sin mayoría", id)
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(rejected) == 0 {
		t.Fatal("el test no ejercitó ningún not_leader: no comprueba nada")
	}
	// Vuelve una réplica: hay mayoría (3 de 5).
	c.start(killed[0])
	if r := c.retry("POST", "/v1/jobs", jobBody("despues"), 20*time.Second); r.status != 201 {
		t.Fatalf("tras recuperar la mayoría: %d %s", r.status, r.body)
	}
	time.Sleep(500 * time.Millisecond)
	got, err := c.jobIDs(c.waitLeader(10*time.Second), false)
	if err != nil {
		t.Fatal(err)
	}
	have := map[string]int{}
	for _, id := range got {
		have[id]++
	}
	if have["antes"] != 1 || have["despues"] != 1 {
		t.Fatalf("lo confirmado debe seguir ahí exactamente una vez: %v", got)
	}
	applied := 0
	for id, n := range have {
		if n > 1 {
			t.Fatalf("%s aparece %d veces", id, n)
		}
		if rejected[id] {
			t.Fatalf("%s fue rechazado con not_leader (nunca se propuso) y apareció después", id)
		}
		if unknown[id] {
			applied++
		}
	}
	t.Logf("sin mayoría: %d intentos rechazados con not_leader (ninguno apareció) y %d con resultado desconocido (%d acabaron aplicados)",
		len(rejected), len(unknown), applied)
}
