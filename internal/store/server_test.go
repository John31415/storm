package store_test

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/John31415/storm/internal/clock"
	"github.com/John31415/storm/internal/httpx"
	"github.com/John31415/storm/internal/store"
)

const (
	tokClient = "tc"
	tokWorker = "tw"
	tokNode   = "tn"
)

type node struct {
	root string
	st   *store.Store
	srv  *httptest.Server
	addr string
}

func newNode(t *testing.T, self string, peers map[string]string) *node {
	t.Helper()
	root := t.TempDir()
	clk := clock.NewManual(time.Unix(1_800_000_000, 0))
	st, err := store.Open(store.Options{Root: root, Clock: clk})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	(&store.Server{Store: st, Auth: httpx.NewAuthenticator(tokClient, tokWorker, tokNode), Self: self, Peers: peers,
		NodeToken: tokNode, Transfer: 5 * time.Second, MaxBlob: 1 << 20, Clock: clk,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil))}).Register(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &node{root: root, st: st, srv: srv, addr: strings.TrimPrefix(srv.URL, "http://")}
}

func call(t *testing.T, method, url, token string, body []byte, hdr map[string]string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, b
}

func errCode(t *testing.T, b []byte) string {
	t.Helper()
	var e httpx.ErrorBody
	if err := json.Unmarshal(b, &e); err != nil {
		t.Fatalf("cuerpo de error no es JSON: %q", b)
	}
	return e.Error
}

func put(t *testing.T, n *node, token, key string, data []byte, sumOverride string) (*http.Response, []byte) {
	t.Helper()
	s := sum(data)
	if sumOverride != "" {
		s = sumOverride
	}
	return call(t, http.MethodPut, n.srv.URL+"/v1/blobs/"+key, token, data, map[string]string{"X-Checksum": s})
}

func TestRoleMatrix(t *testing.T) {
	n := newNode(t, "n1", nil)
	seed := map[string][]byte{"models/j/1/m": []byte("m"), "datasets/d/data": []byte("d")}
	for k, v := range seed {
		if _, err := n.st.Put(k, sum(v), bytes.NewReader(v)); err != nil {
			t.Fatal(err)
		}
	}
	data := []byte("payload")
	cases := []struct {
		name, method, path, token string
		want                      int
	}{
		{"sin token", "PUT", "/v1/blobs/models/j/9/m", "", 401},
		{"token inválido", "GET", "/v1/blobs/models/j/1/m", "zzz", 401},
		{"client escribe dataset", "PUT", "/v1/blobs/datasets/d2/data", tokClient, 201},
		{"client NO escribe modelo", "PUT", "/v1/blobs/models/j/2/m", tokClient, 403},
		{"worker escribe modelo", "PUT", "/v1/blobs/models/j/3/m", tokWorker, 201},
		{"worker NO escribe dataset", "PUT", "/v1/blobs/datasets/d3/data", tokWorker, 403},
		{"client lee modelo", "GET", "/v1/blobs/models/j/1/m", tokClient, 200},
		{"worker lee dataset", "GET", "/v1/blobs/datasets/d/data", tokWorker, 200},
		{"worker NO borra", "DELETE", "/v1/blobs/models/j/1/m", tokWorker, 403},
		{"client NO ve inventario", "GET", "/v1/inventory", tokClient, 403},
		{"worker NO ve inventario", "GET", "/v1/inventory", tokWorker, 403},
		{"worker NO hace pull", "POST", "/v1/pull/models/j/4/m", tokWorker, 403},
		{"node escribe cualquier clave", "PUT", "/v1/blobs/otros/x", tokNode, 201},
		{"clave inválida", "PUT", "/v1/blobs/A/b", tokNode, 422},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var body []byte
			hdr := map[string]string{}
			if c.method == "PUT" {
				body, hdr["X-Checksum"] = data, sum(data)
			}
			if c.method == "DELETE" {
				hdr["X-Checksum"] = sum(seed["models/j/1/m"])
			}
			resp, b := call(t, c.method, n.srv.URL+c.path, c.token, body, hdr)
			if resp.StatusCode != c.want {
				t.Fatalf("%s %s con %q: got %d (%s), want %d", c.method, c.path, c.token, resp.StatusCode, b, c.want)
			}
		})
	}
}

func TestPutGetHeadRoundTripAndErrors(t *testing.T) {
	n := newNode(t, "n1", nil)
	data := []byte("modelo entrenado")
	key := "models/j1/1/model.joblib"
	resp, _ := put(t, n, tokWorker, key, data, "")
	if resp.StatusCode != 201 || resp.Header.Get("X-Checksum") != sum(data) {
		t.Fatalf("primer PUT: %d %v", resp.StatusCode, resp.Header)
	}
	if resp, _ = put(t, n, tokWorker, key, data, ""); resp.StatusCode != 200 {
		t.Fatalf("PUT repetido debe ser 200, got %d", resp.StatusCode)
	}
	resp, b := call(t, "GET", n.srv.URL+"/v1/blobs/"+key, tokClient, nil, nil)
	if resp.StatusCode != 200 || !bytes.Equal(b, data) || resp.Header.Get("X-Checksum") != sum(data) {
		t.Fatalf("GET: %d %q", resp.StatusCode, b)
	}
	resp, b = call(t, "HEAD", n.srv.URL+"/v1/blobs/"+key, tokClient, nil, nil)
	if resp.StatusCode != 200 || resp.Header.Get("X-Checksum") != sum(data) || resp.Header.Get("Content-Length") != "16" || len(b) != 0 {
		t.Fatalf("HEAD: %d %v body=%q", resp.StatusCode, resp.Header, b)
	}
	other := []byte("otro contenido!!")
	if resp, b = put(t, n, tokWorker, key, other, ""); resp.StatusCode != 409 || errCode(t, b) != "blob_conflict" {
		t.Fatalf("contenido distinto: %d %s", resp.StatusCode, b)
	}
	if resp, b = put(t, n, tokWorker, "models/j2/1/m", data, sum([]byte("no es esto"))); resp.StatusCode != 422 || errCode(t, b) != "checksum_mismatch" {
		t.Fatalf("checksum erróneo: %d %s", resp.StatusCode, b)
	}
	if resp, _ = call(t, "GET", n.srv.URL+"/v1/blobs/models/j2/1/m", tokWorker, nil, nil); resp.StatusCode != 404 {
		t.Fatalf("tras un PUT rechazado no debe existir: %d", resp.StatusCode)
	}
	resp, b = call(t, "PUT", n.srv.URL+"/v1/blobs/models/j3/1/m", tokWorker, data, nil)
	if resp.StatusCode != 422 || errCode(t, b) != "validation_error" {
		t.Fatalf("sin X-Checksum: %d %s", resp.StatusCode, b)
	}
	if resp, b = call(t, "GET", n.srv.URL+"/v1/blobs/models/nada/1/m", tokWorker, nil, nil); resp.StatusCode != 404 || errCode(t, b) != "blob_not_found" {
		t.Fatalf("inexistente: %d %s", resp.StatusCode, b)
	}
}

func TestPutTooLarge(t *testing.T) {
	n := newNode(t, "n1", nil) // MaxBlob = 1 MiB
	big := bytes.Repeat([]byte("x"), (1<<20)+10)
	resp, b := put(t, n, tokWorker, "models/j/1/big", big, "")
	if resp.StatusCode != 413 || errCode(t, b) != "blob_too_large" {
		t.Fatalf("got %d %s", resp.StatusCode, b)
	}
	if resp, _ = call(t, "GET", n.srv.URL+"/v1/blobs/models/j/1/big", tokWorker, nil, nil); resp.StatusCode != 404 {
		t.Fatalf("un blob rechazado por tamaño no debe existir: %d", resp.StatusCode)
	}
}

func TestGetCorruptIs500ThenGone(t *testing.T) {
	n := newNode(t, "n1", nil)
	data := []byte("datos que se van a corromper")
	key := "models/j/1/m"
	put(t, n, tokWorker, key, data, "")
	p := filepath.Join(n.root, "blobs", filepath.FromSlash(key))
	raw, _ := os.ReadFile(p)
	raw[len(raw)-1] ^= 0xFF
	if err := os.WriteFile(p, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	resp, b := call(t, "GET", n.srv.URL+"/v1/blobs/"+key, tokWorker, nil, nil)
	if resp.StatusCode != 500 || errCode(t, b) != "blob_corrupt" {
		t.Fatalf("got %d %s", resp.StatusCode, b)
	}
	if resp, _ = call(t, "GET", n.srv.URL+"/v1/blobs/"+key, tokWorker, nil, nil); resp.StatusCode != 404 {
		t.Fatalf("tras la cuarentena debe ser 404, got %d", resp.StatusCode)
	}
}

func TestInventoryRoute(t *testing.T) {
	n := newNode(t, "n7", nil)
	put(t, n, tokWorker, "models/j/1/m", []byte("m"), "")
	put(t, n, tokClient, "datasets/d/data", []byte("d"), "")
	resp, b := call(t, "GET", n.srv.URL+"/v1/inventory?prefix=models/", tokNode, nil, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("got %d %s", resp.StatusCode, b)
	}
	var inv struct {
		NodeID string        `json:"node_id"`
		Blobs  []store.Entry `json:"blobs"`
	}
	if err := json.Unmarshal(b, &inv); err != nil {
		t.Fatal(err)
	}
	if inv.NodeID != "n7" || len(inv.Blobs) != 1 || inv.Blobs[0].Key != "models/j/1/m" || inv.Blobs[0].Checksum != sum([]byte("m")) {
		t.Fatalf("inventario: %+v", inv)
	}
	_, b = call(t, "GET", n.srv.URL+"/v1/inventory?prefix=zzz/", tokNode, nil, nil)
	if !strings.Contains(string(b), `"blobs":[]`) {
		t.Fatalf("un inventario vacío debe ser [] y no null: %s", b)
	}
}

func TestDeleteRoute(t *testing.T) {
	n := newNode(t, "n1", nil)
	data := []byte("borrable")
	key := "models/j/1/m"
	put(t, n, tokWorker, key, data, "")
	url := n.srv.URL + "/v1/blobs/" + key
	if resp, b := call(t, "DELETE", url, tokNode, nil, nil); resp.StatusCode != 422 || errCode(t, b) != "validation_error" {
		t.Fatalf("sin X-Checksum: %d %s", resp.StatusCode, b)
	}
	if resp, b := call(t, "DELETE", url, tokNode, nil, map[string]string{"X-Checksum": sum([]byte("otro"))}); resp.StatusCode != 409 || errCode(t, b) != "blob_conflict" {
		t.Fatalf("checksum distinto: %d %s", resp.StatusCode, b)
	}
	if resp, _ := call(t, "DELETE", url, tokNode, nil, map[string]string{"X-Checksum": sum(data)}); resp.StatusCode != 204 {
		t.Fatalf("borrado: %d", resp.StatusCode)
	}
	if resp, _ := call(t, "GET", url, tokNode, nil, nil); resp.StatusCode != 404 {
		t.Fatalf("tras borrar: %d", resp.StatusCode)
	}
}

func pull(t *testing.T, dst *node, key, from, checksum string) (*http.Response, []byte) {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"from": from, "checksum": checksum})
	return call(t, "POST", dst.srv.URL+"/v1/pull/"+key, tokNode, body, map[string]string{"Content-Type": "application/json"})
}

func TestPullBetweenStores(t *testing.T) {
	src := newNode(t, "n1", nil)
	dst := newNode(t, "n2", map[string]string{"n1": src.addr})
	data := bytes.Repeat([]byte("repara"), 40_000)
	key := "models/j/1/m"
	put(t, src, tokWorker, key, data, "")

	resp, b := pull(t, dst, key, "n1", sum(data))
	if resp.StatusCode != 201 {
		t.Fatalf("pull: %d %s", resp.StatusCode, b)
	}
	if got := readAll(t, dst.st, key); !bytes.Equal(got, data) {
		t.Fatal("el destino no tiene el contenido íntegro")
	}
	if resp, _ = pull(t, dst, key, "n1", sum(data)); resp.StatusCode != 200 {
		t.Fatalf("pull repetido debe ser 200, got %d", resp.StatusCode)
	}
	if resp, b = pull(t, dst, "models/j/1/otra", "n9", sum(data)); resp.StatusCode != 422 || errCode(t, b) != "validation_error" {
		t.Fatalf("origen desconocido: %d %s", resp.StatusCode, b)
	}
	if resp, b = pull(t, dst, "models/j/1/otra", "n2", sum(data)); resp.StatusCode != 422 {
		t.Fatalf("origen = este nodo: %d %s", resp.StatusCode, b)
	}
	// el origen sirve bytes distintos de los que el líder espera: nunca queda un blob en el destino
	put(t, src, tokWorker, "models/j/2/m", []byte("lo que hay en el origen"), "")
	if resp, b = pull(t, dst, "models/j/2/m", "n1", sum([]byte("lo que el líder esperaba"))); resp.StatusCode != 422 || errCode(t, b) != "checksum_mismatch" {
		t.Fatalf("origen con contenido distinto: %d %s", resp.StatusCode, b)
	}
	if _, err := dst.st.Stat("models/j/2/m"); err == nil {
		t.Fatal("un pull con checksum erróneo dejó un blob")
	}
	if resp, b = pull(t, dst, "models/j/3/falta", "n1", sum(data)); resp.StatusCode != 502 || errCode(t, b) != "source_unavailable" {
		t.Fatalf("origen sin el blob: %d %s", resp.StatusCode, b)
	}
	src.srv.Close()
	if resp, b = pull(t, dst, "models/j/4/m", "n1", sum(data)); resp.StatusCode != 502 || errCode(t, b) != "source_unavailable" {
		t.Fatalf("origen caído: %d %s", resp.StatusCode, b)
	}
}

func TestLoadSettings(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	s, err := store.LoadSettings(env(nil))
	if err != nil || s != store.DefaultSettings() {
		t.Fatalf("defaults: %+v %v", s, err)
	}
	s, err = store.LoadSettings(env(map[string]string{"STORM_STORE_TRANSFER_TIMEOUT_MS": "1500", "STORM_STORE_MAX_BLOB_MB": "2"}))
	if err != nil || s.Transfer != 1500*time.Millisecond || s.MaxBlob != 2<<20 {
		t.Fatalf("valores: %+v %v", s, err)
	}
	if _, err = store.LoadSettings(env(map[string]string{"STORM_STORE_TRANSFER_TIMEOUT_MS": "0", "STORM_STORE_MAX_BLOB_MB": "x"})); err == nil ||
		!strings.Contains(err.Error(), "TRANSFER") || !strings.Contains(err.Error(), "MAX_BLOB") {
		t.Fatalf("debe informar de TODOS los errores a la vez: %v", err)
	}
}
