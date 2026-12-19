// Comando store: proceso del nodo que guarda blobs inmutables con checksum (docs/STORE.md).
// Abre Root=<STORM_DATA_DIR>/store, limpia temporales de una caída anterior y monta las rutas
// de PROTOCOLO §6 con la matriz de roles de STORE.md §8.
package main

import (
	"context"
	"net/http"
	"path/filepath"

	"github.com/John31415/storm/internal/clock"
	"github.com/John31415/storm/internal/service"
	"github.com/John31415/storm/internal/store"
)

func main() {
	service.Main(service.Options{Component: "store", Setup: setup})
}

func setup(_ context.Context, mux *http.ServeMux, d service.Deps) (func(), error) {
	set, err := store.LoadSettings(d.Getenv)
	if err != nil {
		return nil, err
	}
	st, err := store.Open(store.Options{Root: filepath.Join(d.Config.DataDir, "store"), Clock: clock.Real{}})
	if err != nil {
		return nil, err
	}
	(&store.Server{Store: st, Auth: d.Auth, Self: d.Config.NodeID, Peers: d.Config.StorePeers,
		NodeToken: d.Config.Tokens.Node, Transfer: set.Transfer, MaxBlob: set.MaxBlob,
		Clock: clock.Real{}, Log: d.Log}).Register(mux)
	d.Log.Info("store_started", "transfer_ms", set.Transfer.Milliseconds(), "max_blob_mb", set.MaxBlob>>20)
	return nil, nil
}
