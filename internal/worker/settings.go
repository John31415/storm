package worker

import (
	"fmt"
	"path/filepath"
	"sort"
	"strconv"
	"time"
)

// Settings son los parámetros del agente (docs/WORKERS.md §6), todos por entorno.
type Settings struct {
	Heartbeat, RPCTimeout, ClaimPoll, SelfLease time.Duration
	Slots, CPUs                                 int
	DatasetsRoot, ArtifactsRoot, WorkDir        string
	TickEvery                                   time.Duration // resolución del bucle; no es un parámetro de protocolo
}

// LoadSettings lee el entorno con el MISMO getenv con el que se cargó Config.
func LoadSettings(getenv func(string) string, dataDir string) (Settings, error) {
	var err error
	ms := func(key string, def int) time.Duration {
		raw := getenv(key)
		if raw == "" {
			return time.Duration(def) * time.Millisecond
		}
		n, e := strconv.Atoi(raw)
		if e != nil || n <= 0 {
			err = fmt.Errorf("%s debe ser un entero > 0 (ms), recibí %q", key, raw)
			return 0
		}
		return time.Duration(n) * time.Millisecond
	}
	num := func(key string, def int) int {
		raw := getenv(key)
		if raw == "" {
			return def
		}
		n, e := strconv.Atoi(raw)
		if e != nil || n < 1 {
			err = fmt.Errorf("%s debe ser un entero >= 1, recibí %q", key, raw)
			return def
		}
		return n
	}
	str := func(key, def string) string {
		if v := getenv(key); v != "" {
			return v
		}
		return def
	}
	s := Settings{
		Heartbeat:     ms("STORM_WORKER_HEARTBEAT_MS", 1000),
		RPCTimeout:    ms("STORM_WORKER_RPC_TIMEOUT_MS", 1000),
		ClaimPoll:     ms("STORM_WORKER_CLAIM_MS", 500),
		SelfLease:     ms("STORM_WORKER_SELF_LEASE_MS", 5000),
		Slots:         num("STORM_WORKER_SLOTS", 1),
		CPUs:          num("STORM_WORKER_CPUS", 2),
		DatasetsRoot:  str("STORM_DATASETS_ROOT", "/data/datasets"),
		ArtifactsRoot: str("STORM_ARTIFACTS_ROOT", "/data/artifacts"),
		WorkDir:       str("STORM_WORKER_WORKDIR", filepath.Join(dataDir, "work")),
		TickEvery:     100 * time.Millisecond,
	}
	if err != nil {
		return Settings{}, err
	}
	// Una autoexpiración menor que el latido mataría a un worker sano en cada ciclo; la que
	// no deja margen para un RPC fallido tampoco tolera ni un solo latido perdido.
	if s.SelfLease < s.Heartbeat+s.RPCTimeout {
		return Settings{}, fmt.Errorf("STORM_WORKER_SELF_LEASE_MS (%v) debe ser >= heartbeat + rpc_timeout (%v)", s.SelfLease, s.Heartbeat+s.RPCTimeout)
	}
	return s, nil
}

func (s Settings) AgentConfig(nodeID, addr string) Config {
	return Config{NodeID: nodeID, Addr: addr, CPUs: s.CPUs, Slots: s.Slots, Heartbeat: s.Heartbeat,
		ClaimPoll: s.ClaimPoll, SelfLease: s.SelfLease, WorkDir: s.WorkDir}
}

// OrderEndpoints devuelve las direcciones de meta con la del propio nodo primero (menor
// latencia y funciona si el resto del clúster no se ve) y las demás por node_id: el orden
// es determinista, así dos arranques iguales hacen los mismos intentos.
func OrderEndpoints(self string, peers map[string]string) []string {
	ids := make([]string, 0, len(peers))
	for id := range peers {
		if id != self {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	out := make([]string, 0, len(peers))
	if a, ok := peers[self]; ok {
		out = append(out, a)
	}
	for _, id := range ids {
		out = append(out, peers[id])
	}
	return out
}
