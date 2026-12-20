// Comando meta: réplica del grupo Raft que guarda datasets, jobs y modelos
// (docs/RAFT.md). Abre su WAL, arranca el nodo Raft, monta las rutas de
// PROTOCOLO §4 (rol client) y la ruta interna de Raft (rol node).
package main

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"fmt"
	mrand "math/rand"
	"net/http"
	"os"
	"path/filepath"
	"sort"

	"github.com/John31415/storm/internal/clock"
	"github.com/John31415/storm/internal/httpx"
	"github.com/John31415/storm/internal/meta"
	"github.com/John31415/storm/internal/raft"
	"github.com/John31415/storm/internal/raft/raftnet"
	"github.com/John31415/storm/internal/service"
)

func main() {
	service.Main(service.Options{Component: "meta", Setup: setup})
}

// setup crea el estado del proceso. Devuelve la limpieza, que service.Run ejecuta
// DESPUÉS de apagar el servidor HTTP: ninguna petición en vuelo usa un nodo parado.
func setup(ctx context.Context, mux *http.ServeMux, d service.Deps) (func(), error) {
	cfg := d.Config
	settings, err := meta.LoadSettings(d.Getenv)
	if err != nil {
		return nil, err
	}
	// Membresía y scheduling de workers (docs/WORKERS.md §6). Todas las réplicas deben
	// arrancar con los mismos valores: el líder los impone y los entrega en register.
	wsettings, err := meta.LoadWorkerSettings(d.Getenv)
	if err != nil {
		return nil, err
	}
	if wsettings.MinReplicas > len(cfg.MetaPeers) { // misconfiguración: ningún commit podría cumplirlo
		return nil, fmt.Errorf("STORM_META_MIN_REPLICAS (%d) supera el número de nodos (%d)", wsettings.MinReplicas, len(cfg.MetaPeers))
	}
	ids := make([]string, 0, len(cfg.MetaPeers))
	for id := range cfg.MetaPeers {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	// Si el WAL está dañado en medio, o es de otro nodo/conjunto de pares, el proceso
	// NO arranca (RAFT.md §5): mejor caído que mintiendo.
	st, err := raft.OpenFileStorage(filepath.Join(cfg.DataDir, "meta"), cfg.NodeID, ids, d.Log)
	if err != nil {
		return nil, err
	}
	var seed [8]byte
	if _, err := crand.Read(seed[:]); err != nil {
		st.Close()
		return nil, err
	}
	rcfg := raft.DefaultConfig(cfg.NodeID, ids, mrand.New(mrand.NewSource(int64(binary.LittleEndian.Uint64(seed[:])))))
	settings.Apply(&rcfg)
	// Un fallo de disco es irrecuperable para esta réplica: parada segura (fail-stop).
	// nodeinit no reinicia por defecto, así que queda como un fallo real de proceso.
	rcfg.OnHalt = func(err error) {
		d.Log.Error("meta_halted_exiting", "error", err.Error())
		os.Exit(3)
	}

	state := meta.NewState()
	tr := raftnet.NewTransport(cfg.NodeID, cfg.MetaPeers, cfg.Tokens.Node, settings.RPCTimeout, d.Log)
	node, err := raft.New(rcfg, st, tr, state, clock.Real{}, d.Log)
	if err != nil {
		tr.Close()
		st.Close()
		return nil, err
	}
	mux.Handle("POST "+raftnet.Path, d.Auth.Require(httpx.RoleNode)(
		raftnet.Handler(cfg.NodeID, cfg.MetaPeers, func(from string, m raft.Message) { node.Step(from, m) }, d.Log)))
	rep := meta.RaftReplica{Node: node}
	live := meta.NewLiveness() // memoria del líder (D-1): la comparten las rutas y el scheduler
	(&meta.Server{Rep: rep, State: state, Self: cfg.NodeID, Addrs: cfg.MetaPeers,
		Clock: clock.Real{}, Log: d.Log, Settings: wsettings, Live: live}).Register(mux, d.Auth)
	sched := &meta.Scheduler{Rep: rep, State: state, Clock: clock.Real{}, Live: live, Cfg: wsettings,
		Term: func() uint64 { return uint64(node.Status().Term) }, Log: d.Log}

	rs, err := meta.LoadRepairSettings(d.Getenv, wsettings.MinReplicas)
	if err != nil {
		tr.Close()
		st.Close()
		return nil, err
	}
	var repairer *meta.Repairer
	if storeIDs := sortedKeys(cfg.StorePeers); len(storeIDs) > 0 {
		stores := &meta.HTTPStores{Peers: cfg.StorePeers, Token: cfg.Tokens.Node, RPC: rs.RPC, PullTimeout: rs.Pull}
		repairer = &meta.Repairer{Rep: rep, State: state, Clock: clock.Real{}, Stores: stores, Nodes: storeIDs, Cfg: rs,
			Term: func() uint64 { return uint64(node.Status().Term) }, Log: d.Log}
	}

	node.Start()
	schedCtx, stopSched := context.WithCancel(context.Background())
	schedDone := make(chan struct{})
	go func() { defer close(schedDone); sched.Run(schedCtx) }() // solo actúa mientras este nodo es líder
	repairDone := make(chan struct{})
	go func() { // reparador y reconciliador (docs/STORE.md §10-11): también solo actúan en el líder
		defer close(repairDone)
		if repairer != nil {
			repairer.Run(schedCtx)
		}
	}()
	hs, es, _ := st.Load()
	d.Log.Info("meta_started", "peers", ids, "term", hs.Term, "log_entries", len(es),
		"min_replicas", wsettings.MinReplicas, "store_grace_ms", rs.StoreGrace.Milliseconds(), "repair_tick_ms", rs.Tick.Milliseconds(),
		"worker_lease_ms", wsettings.Lease.Milliseconds(), "max_attempts", wsettings.MaxAttempts, "max_queue", wsettings.MaxQueue,
		"heartbeat_ms", settings.Heartbeat.Milliseconds(),
		"election_ms", fmt.Sprintf("%d-%d", settings.ElectionMin.Milliseconds(), settings.ElectionMax.Milliseconds()))
	return func() {
		stopSched() // primero scheduler y reparador: ningún tick usa un nodo parado
		<-schedDone
		<-repairDone
		node.Stop()
		tr.Close()
		st.Close()
	}, nil
}

func sortedKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
