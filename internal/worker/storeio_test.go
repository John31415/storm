package worker_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/John31415/storm/internal/blobclient"
	"github.com/John31415/storm/internal/clock"
	"github.com/John31415/storm/internal/httpx"
	"github.com/John31415/storm/internal/store"
	"github.com/John31415/storm/internal/worker"
)

type tnode struct {
	st  *store.Store
	srv *httptest.Server
}

func storeCluster(t *testing.T) (map[string]*tnode, *blobclient.Client) {
	t.Helper()
	nodes := map[string]*tnode{}
	peers := map[string]string{}
	for _, id := range []string{"n1", "n2", "n3", "n4", "n5"} {
		clk := clock.NewManual(time.Unix(1_800_000_000, 0))
		st, err := store.Open(store.Options{Root: t.TempDir(), Clock: clk})
		if err != nil {
			t.Fatal(err)
		}
		mux := http.NewServeMux()
		(&store.Server{Store: st, Auth: httpx.NewAuthenticator("tc", "tw", "tn"), Self: id, NodeToken: "tn",
			Transfer: 5 * time.Second, MaxBlob: 8 << 20, Clock: clk, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}).Register(mux)
		srv := httptest.NewServer(mux)
		t.Cleanup(srv.Close)
		nodes[id] = &tnode{st, srv}
		peers[id] = strings.TrimPrefix(srv.URL, "http://")
	}
	return nodes, &blobclient.Client{Self: "n2", Peers: peers, Token: "tw", RF: 3, Transfer: 5 * time.Second,
		Deadline: time.Second, Retry: 30 * time.Millisecond, Clock: clock.Real{}}
}

func TestStoreSinkReportsOnlyConfirmedReplicas(t *testing.T) {
	nodes, c := storeCluster(t)
	f := filepath.Join(t.TempDir(), "model.joblib")
	if err := os.WriteFile(f, []byte("modelo"), 0o644); err != nil {
		t.Fatal(err)
	}
	art, err := worker.StoreSink{C: c}.Put(context.Background(), "models/j/1/model.joblib", f)
	if err != nil || len(art.Replicas) != 3 || art.Replicas[0] != "n2" || art.Key != "models/j/1/model.joblib" {
		t.Fatalf("%+v %v", art, err)
	}
	for _, id := range art.Replicas {
		if _, err := nodes[id].st.Stat(art.Key); err != nil {
			t.Fatalf("%s figura como réplica pero no tiene el blob: %v", id, err)
		}
	}
	// con 3 store caídos el sink devuelve error y NINGÚN artefacto (el agente no enviará commit)
	for _, id := range []string{"n1", "n3", "n4"} {
		nodes[id].srv.Close()
	}
	if a, err := (worker.StoreSink{C: c}).Put(context.Background(), "models/j/2/model.joblib", f); err == nil || len(a.Replicas) != 0 {
		t.Fatalf("sin RF debe fallar: %+v %v", a, err)
	}
}

func TestStoreDatasetsMaterializesVerifiesAndCaches(t *testing.T) {
	nodes, c := storeCluster(t)
	data := bytes.Repeat([]byte("a,b\n1,2\n"), 1000)
	seed := filepath.Join(t.TempDir(), "seed.csv")
	_ = os.WriteFile(seed, data, 0o644)
	c.Token = "tw"
	// los datasets los escribe el api (rol client); aquí se siembran directo en 3 store
	cc := *c
	cc.Token = "tc"
	art, err := cc.Put(context.Background(), "datasets/d-1/data", seed)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	ds := worker.StoreDatasets{C: c, Root: root}
	ref := worker.DatasetRef{ID: "d-1", BlobKey: art.Key, Checksum: art.Checksum, Format: "csv", Replicas: art.Replicas}
	rel, err := ds.Materialize(context.Background(), ref)
	if err != nil || !strings.HasPrefix(rel, ".storm-cache/d-1/") || !strings.HasSuffix(rel, ".csv") {
		t.Fatalf("%q %v", rel, err)
	}
	if got, _ := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel))); !bytes.Equal(got, data) {
		t.Fatal("contenido distinto")
	}
	for _, n := range nodes {
		n.srv.Close()
	}
	if rel2, err := ds.Materialize(context.Background(), ref); err != nil || rel2 != rel {
		t.Fatalf("la segunda vez sale del caché: %q %v", rel2, err)
	}
	// dataset registrado por ruta (sin blob): error claro, no una lectura del disco del nodo
	if _, err := ds.Materialize(context.Background(), worker.DatasetRef{ID: "d-2", Path: "x.csv"}); err == nil || !strings.Contains(err.Error(), "blobctl") {
		t.Fatalf("sin blob debe fallar con un mensaje accionable: %v", err)
	}
	if _, err := ds.Materialize(context.Background(), worker.DatasetRef{ID: "../x", BlobKey: "datasets/x/data", Checksum: "sha256:aa"}); err == nil {
		t.Fatal("un id con ../ no debe usarse como ruta del caché")
	}
}
