package blobclient_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/John31415/storm/internal/blobclient"
	"github.com/John31415/storm/internal/clock"
	"github.com/John31415/storm/internal/httpx"
	"github.com/John31415/storm/internal/store"
)

type snode struct {
	id   string
	root string
	st   *store.Store
	srv  *httptest.Server
}

var ids5 = []string{"n1", "n2", "n3", "n4", "n5"}

// newCluster levanta un store real (httptest) por id. wrap permite interponer un fallo.
func newCluster(t *testing.T, wrap map[string]func(http.Handler) http.Handler) map[string]*snode {
	t.Helper()
	out := map[string]*snode{}
	for _, id := range ids5 {
		root := t.TempDir()
		clk := clock.NewManual(time.Unix(1_800_000_000, 0))
		st, err := store.Open(store.Options{Root: root, Clock: clk})
		if err != nil {
			t.Fatal(err)
		}
		mux := http.NewServeMux()
		(&store.Server{Store: st, Auth: httpx.NewAuthenticator("tc", "tw", "tn"), Self: id, NodeToken: "tn",
			Transfer: 5 * time.Second, MaxBlob: 8 << 20, Clock: clk, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}).Register(mux)
		var h http.Handler = mux
		if w := wrap[id]; w != nil {
			h = w(h)
		}
		srv := httptest.NewServer(h)
		t.Cleanup(srv.Close)
		out[id] = &snode{id: id, root: root, st: st, srv: srv}
	}
	return out
}

func client(nodes map[string]*snode, self string) *blobclient.Client {
	peers := map[string]string{}
	for id, n := range nodes {
		peers[id] = strings.TrimPrefix(n.srv.URL, "http://")
	}
	return &blobclient.Client{Self: self, Peers: peers, Token: "tw", RF: 3, Transfer: 5 * time.Second,
		Deadline: 2 * time.Second, Retry: 30 * time.Millisecond, Clock: clock.Real{}}
}

func writeTmp(t *testing.T, data []byte) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "model.joblib")
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func holders(nodes map[string]*snode, key string) []string {
	var out []string
	for _, id := range ids5 {
		if _, err := nodes[id].st.Stat(key); err == nil {
			out = append(out, id)
		}
	}
	return out
}

func contains(l []string, s string) bool {
	for _, x := range l {
		if x == s {
			return true
		}
	}
	return false
}

func TestOrderIsDeterministicAndSelfFirst(t *testing.T) {
	c := client(newCluster(t, nil), "n3")
	a, b := c.Order("models/j/1/m"), c.Order("models/j/1/m")
	if len(a) != 5 || a[0] != "n3" || strings.Join(a, ",") != strings.Join(b, ",") {
		t.Fatalf("orden: %v %v", a, b)
	}
	seen := map[string]bool{}
	for _, id := range a {
		seen[id] = true
	}
	if len(seen) != 5 {
		t.Fatalf("el orden debe contener cada nodo una vez: %v", a)
	}
	if o := c.Order("models/otro/1/m"); strings.Join(o[1:], ",") == strings.Join(a[1:], ",") {
		t.Log("aviso: dos claves dieron el mismo orden (posible pero improbable)")
	}
	c.Self = ""
	if o := c.Order("k/x"); len(o) != 5 {
		t.Fatalf("sin Self también hay 5 candidatos: %v", o)
	}
}

func TestPutReplicatesToExactlyThree(t *testing.T) {
	nodes := newCluster(t, nil)
	c := client(nodes, "n1")
	data := bytes.Repeat([]byte("modelo"), 30_000)
	art, err := c.Put(context.Background(), "models/j/1/m", writeTmp(t, data))
	if err != nil {
		t.Fatal(err)
	}
	if len(art.Replicas) != 3 || art.Replicas[0] != "n1" || art.Size != int64(len(data)) || !strings.HasPrefix(art.Checksum, "sha256:") {
		t.Fatalf("artefacto: %+v", art)
	}
	h := holders(nodes, "models/j/1/m")
	if strings.Join(h, ",") != strings.Join(sorted(art.Replicas), ",") || len(h) != 3 {
		t.Fatalf("el blob debe estar en EXACTAMENTE las réplicas reportadas: reportadas %v, reales %v", art.Replicas, h)
	}
}

func sorted(in []string) []string {
	out := append([]string(nil), in...)
	for i := range out {
		for j := i + 1; j < len(out); j++ {
			if out[j] < out[i] {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	return out
}

func TestPutSkipsADeadCandidate(t *testing.T) {
	nodes := newCluster(t, nil)
	c := client(nodes, "n1")
	order := c.Order("models/j/1/m")
	nodes[order[1]].srv.Close() // el segundo candidato está caído
	art, err := c.Put(context.Background(), "models/j/1/m", writeTmp(t, []byte("datos")))
	if err != nil || len(art.Replicas) != 3 || contains(art.Replicas, order[1]) {
		t.Fatalf("%+v %v", art, err)
	}
}

// El caso del doble fallo: con 2 nodos caídos quedan 3 vivos y RF=3 cabe exactamente ahí.
func TestPutSurvivesTwoDeadNodes(t *testing.T) {
	nodes := newCluster(t, nil)
	c := client(nodes, "n1")
	order := c.Order("models/j/1/m")
	nodes[order[2]].srv.Close()
	nodes[order[3]].srv.Close()
	art, err := c.Put(context.Background(), "models/j/1/m", writeTmp(t, []byte("datos")))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{order[0], order[1], order[4]}
	if strings.Join(sorted(art.Replicas), ",") != strings.Join(sorted(want), ",") {
		t.Fatalf("debían ser exactamente los 3 vivos %v, got %v", want, art.Replicas)
	}
}

// Con 3 nodos caídos NO se promete RF=3: error, sin artefacto, dentro del plazo.
func TestPutFailsWithThreeDeadNodes(t *testing.T) {
	nodes := newCluster(t, nil)
	c := client(nodes, "n1")
	c.Deadline = 600 * time.Millisecond
	order := c.Order("models/j/1/m")
	for _, id := range order[2:] {
		nodes[id].srv.Close()
	}
	start := time.Now()
	art, err := c.Put(context.Background(), "models/j/1/m", writeTmp(t, []byte("datos")))
	var ins *blobclient.ErrInsufficient
	if !errors.As(err, &ins) || len(ins.Confirmed) != 2 || len(art.Replicas) != 0 {
		t.Fatalf("esperaba ErrInsufficient con 2 confirmadas: %v %+v", err, art)
	}
	if el := time.Since(start); el > 3*time.Second {
		t.Fatalf("debe respetar el plazo, tardó %v", el)
	}
}

// Un fallo transitorio de un store (500 la primera vez) se supera reintentando, aunque solo
// queden 3 nodos vivos y no haya candidato de reserva.
func TestPutRetriesATransientFailure(t *testing.T) {
	var calls atomic.Int32
	flaky := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && calls.Add(1) == 1 {
				http.Error(w, `{"error":"internal_error","detail":"fallo inyectado"}`, http.StatusInternalServerError)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
	// n2 será uno de los 3 vivos: se envuelve cualquiera y se comprueba después.
	nodes := newCluster(t, map[string]func(http.Handler) http.Handler{"n2": flaky, "n3": flaky, "n4": flaky, "n5": flaky})
	c := client(nodes, "n1")
	order := c.Order("models/j/1/m")
	for _, id := range order[3:] {
		nodes[id].srv.Close() // quedan order[0..2] vivos
	}
	art, err := c.Put(context.Background(), "models/j/1/m", writeTmp(t, []byte("datos")))
	if err != nil || len(art.Replicas) != 3 {
		t.Fatalf("%+v %v", art, err)
	}
	if calls.Load() < 1 {
		t.Fatal("el fallo inyectado no se ejerció (control positivo)")
	}
}

func TestPutConflictIsDefinitive(t *testing.T) {
	nodes := newCluster(t, nil)
	c := client(nodes, "n1")
	other := []byte("otro contenido")
	if _, err := nodes["n1"].st.Put("models/j/1/m", sum(other), bytes.NewReader(other)); err != nil {
		t.Fatal(err)
	}
	_, err := c.Put(context.Background(), "models/j/1/m", writeTmp(t, []byte("contenido nuevo")))
	if !errors.Is(err, blobclient.ErrConflict) {
		t.Fatalf("esperaba ErrConflict, got %v", err)
	}
}

func TestGetFallsBackVerifiesAndCaches(t *testing.T) {
	var forgeID atomic.Value // node_id que, mientras tanto, miente con 200 en los GET
	forgeID.Store("")
	wrap := map[string]func(http.Handler) http.Handler{}
	for _, id := range ids5 {
		id := id
		wrap[id] = func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet && forgeID.Load().(string) == id {
					w.WriteHeader(200)
					_, _ = w.Write([]byte("bytes falsificados"))
					return
				}
				next.ServeHTTP(w, r)
			})
		}
	}
	nodes := newCluster(t, wrap)
	c := client(nodes, "n1")
	data := bytes.Repeat([]byte("real"), 5000)
	art, err := c.Put(context.Background(), "models/j/1/m", writeTmp(t, data))
	if err != nil {
		t.Fatal(err)
	}
	// 1ª réplica: corrupta en disco (500 blob_corrupt); 2ª: miente con 200 (la descarta el hash)
	first, second := art.Replicas[0], art.Replicas[1]
	p := filepath.Join(nodes[first].root, "blobs", "models/j/1/m")
	raw, _ := os.ReadFile(p)
	raw[len(raw)-1] ^= 0xFF
	if err := os.WriteFile(p, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	forgeID.Store(second)

	dst := filepath.Join(t.TempDir(), "sub", "model.joblib")
	if err := c.Get(context.Background(), "models/j/1/m", art.Checksum, art.Replicas, dst); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(dst); !bytes.Equal(got, data) {
		t.Fatal("el contenido descargado no es el original")
	}
	for _, n := range nodes {
		n.srv.Close() // la caché por contenido no necesita red
	}
	if err := c.Get(context.Background(), "models/j/1/m", art.Checksum, art.Replicas, dst); err != nil {
		t.Fatalf("con dst válido no debe usar la red: %v", err)
	}
}

func TestGetUnavailableAndLeavesNoPartialFile(t *testing.T) {
	nodes := newCluster(t, nil)
	c := client(nodes, "n1")
	for _, n := range nodes {
		n.srv.Close()
	}
	dir := t.TempDir()
	err := c.Get(context.Background(), "models/j/1/m", "sha256:"+strings.Repeat("0", 64), nil, filepath.Join(dir, "m"))
	var un *blobclient.ErrUnavailable
	if !errors.As(err, &un) {
		t.Fatalf("esperaba ErrUnavailable: %v", err)
	}
	if ents, _ := os.ReadDir(dir); len(ents) != 0 {
		t.Fatalf("no debe quedar ningún fichero (ni .part): %v", ents)
	}
}

func TestSettings(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	if s, err := blobclient.LoadSettings(env(nil)); err != nil || s != blobclient.DefaultSettings() || s.RF != 3 {
		t.Fatalf("%+v %v", s, err)
	}
	s, err := blobclient.LoadSettings(env(map[string]string{"STORM_STORE_RF": "2", "STORM_STORE_UPLOAD_DEADLINE_MS": "1000"}))
	if err != nil || s.RF != 2 || s.Deadline != time.Second {
		t.Fatalf("%+v %v", s, err)
	}
	if _, err := blobclient.LoadSettings(env(map[string]string{"STORM_STORE_RF": "0", "STORM_STORE_RETRY_MS": "x"})); err == nil ||
		!strings.Contains(err.Error(), "STORM_STORE_RF") || !strings.Contains(err.Error(), "STORM_STORE_RETRY_MS") {
		t.Fatalf("debe informar de todos los errores: %v", err)
	}
	c := &blobclient.Client{Peers: map[string]string{"n1": "a"}, RF: 3, Transfer: 1, Deadline: 1, Retry: 1, Clock: clock.Real{}}
	if c.Validate() == nil {
		t.Fatal("RF=3 con un solo store debe ser inválido")
	}
}

func sum(b []byte) string { h := sha256.Sum256(b); return "sha256:" + hex.EncodeToString(h[:]) }
