// Comando worker: agente de entrenamiento del nodo (docs/WORKERS.md §8). Se registra en
// `meta`, latea, reclama jobs y ejecuta el runner Python; toda la política está en
// internal/worker. Responde /healthz (lo monta internal/service).
package main

import (
	"context"
	"net"
	"net/http"
	"os"

	"github.com/John31415/storm/internal/blobclient"
	"github.com/John31415/storm/internal/clock"
	"github.com/John31415/storm/internal/httpx"
	"github.com/John31415/storm/internal/service"
	"github.com/John31415/storm/internal/worker"
)

func main() {
	service.Main(service.Options{Component: "worker", Setup: setup})
}

func setup(ctx context.Context, _ *http.ServeMux, d service.Deps) (func(), error) {
	cfg := d.Config
	s, err := worker.LoadSettings(d.Getenv, cfg.DataDir)
	if err != nil {
		return nil, err
	}
	_, port, err := net.SplitHostPort(cfg.Listen)
	if err != nil {
		return nil, err
	}
	bs, err := blobclient.LoadSettings(d.Getenv)
	if err != nil {
		return nil, err
	}
	blobs := &blobclient.Client{Self: cfg.NodeID, Peers: cfg.StorePeers, Token: cfg.Tokens.Worker, RF: bs.RF,
		Transfer: bs.Transfer, Deadline: bs.Deadline, Retry: bs.Retry, Clock: clock.Real{}}
	if err := blobs.Validate(); err != nil {
		return nil, err
	}
	meta := &worker.HTTPMeta{
		Endpoints: worker.OrderEndpoints(cfg.NodeID, cfg.MetaPeers),
		Client:    httpx.NewClient(s.RPCTimeout, cfg.Tokens.Worker),
	}
	agent := worker.New(s.AgentConfig(cfg.NodeID, net.JoinHostPort(cfg.NodeID, port)), worker.Deps{
		Meta:     meta,
		Runner:   worker.ExecRunner{Env: []string{"STORM_DATASETS_ROOT=" + s.DatasetsRoot}, Stderr: os.Stderr},
		Sink:     worker.StoreSink{C: blobs},
		Datasets: worker.StoreDatasets{C: blobs, Root: s.DatasetsRoot},
		Clock:    clock.Real{},
		Log:      d.Log,
	})
	lctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); agent.Loop(lctx, s.TickEvery) }()
	return func() { cancel(); <-done }, nil
}
