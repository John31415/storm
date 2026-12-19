package meta

import (
	"net/http"
	"time"

	"github.com/John31415/storm/internal/httpx"
)

// Rutas de PROTOCOLO §5 (rol worker) y GET /v1/workers. docs/WORKERS.md §4:
//   - register, started, commit y fail son escrituras Raft;
//   - heartbeat y claim son LECTURAS linealizables (ReadIndex) que actualizan la memoria del
//     líder (Liveness): una mayoría confirma al líder después de recibir el latido, así que
//     un líder depuesto en una minoría no puede renovar leases.

func (s *Server) registerWorkerRoutes(mux *http.ServeMux, auth *httpx.Authenticator) {
	wk := auth.Require(httpx.RoleWorker)
	mux.Handle("POST /v1/workers/register", wk(http.HandlerFunc(s.workerRegister)))
	mux.Handle("POST /v1/workers/heartbeat", wk(http.HandlerFunc(s.workerHeartbeat)))
	mux.Handle("POST /v1/workers/claim", wk(http.HandlerFunc(s.workerClaim)))
	mux.Handle("POST /v1/jobs/{id}/started", wk(http.HandlerFunc(s.jobStarted)))
	mux.Handle("POST /v1/jobs/{id}/commit", wk(http.HandlerFunc(s.jobCommit)))
	mux.Handle("POST /v1/jobs/{id}/fail", wk(http.HandlerFunc(s.jobFail)))
}

func (s *Server) workerRegister(w http.ResponseWriter, r *http.Request) {
	var b struct {
		NodeID string `json:"node_id"`
		Addr   string `json:"addr"`
		CPUs   int    `json:"cpus"`
		Slots  int    `json:"slots"`
		Nonce  string `json:"nonce"`
	}
	if err := httpx.DecodeJSON(w, r, &b); err != nil {
		invalid(w, err.Error())
		return
	}
	if b.Slots == 0 {
		b.Slots = 1
	}
	switch {
	case b.NodeID == "" || b.Addr == "" || b.Nonce == "":
		invalid(w, "node_id, addr y nonce son obligatorios")
	case b.CPUs < 1 || b.Slots < 1:
		invalid(w, "cpus y slots deben ser >= 1")
	case tooLong(b.NodeID, b.Addr, b.Nonce):
		invalid(w, "un campo supera los 256 caracteres")
	default:
		now := s.now()
		s.proposeThen(w, r, Register{NodeID: b.NodeID, Addr: b.Addr, CPUs: b.CPUs, Slots: b.Slots, Nonce: b.Nonce, At: now},
			http.StatusOK, func(res Result) any {
				return map[string]any{"node_id": res.Worker.NodeID, "incarnation": res.Worker.Incarnation,
					"heartbeat_ms": s.Settings.Heartbeat.Milliseconds(), "lease_ms": s.Settings.Lease.Milliseconds()}
			},
			func(res Result) { s.Live.Beat(res.Worker.NodeID, now, nil) }) // registrarse también es un latido
	}
}

type workerIdent struct {
	NodeID      string   `json:"node_id"`
	Incarnation int      `json:"incarnation"`
	Running     []JobRef `json:"running"`
	FreeSlots   int      `json:"free_slots"`
}

func (s *Server) decodeIdent(w http.ResponseWriter, r *http.Request) (workerIdent, bool) {
	var b workerIdent
	if err := httpx.DecodeJSON(w, r, &b); err != nil {
		invalid(w, err.Error())
		return b, false
	}
	if b.NodeID == "" || b.Incarnation < 1 || len(b.Running) > 1024 {
		invalid(w, "node_id e incarnation >= 1 son obligatorios (running admite hasta 1024 intentos)")
		return b, false
	}
	return b, true
}

func (s *Server) identError(w http.ResponseWriter, e *Error) {
	httpx.WriteError(w, statusOf(e.Code), e.Code, e.Detail)
}

// workerHeartbeat renueva al worker y a los intentos que declara y devuelve los que debe
// abandonar (`revoke`): los que el estado ya no le atribuye.
func (s *Server) workerHeartbeat(w http.ResponseWriter, r *http.Request) {
	b, ok := s.decodeIdent(w, r)
	if !ok {
		return
	}
	now := s.now()
	revoke := []JobRef{}
	var ident *Error
	if err := s.Rep.Read(r.Context(), func() {
		if ident = s.State.CheckWorker(b.NodeID, b.Incarnation); ident != nil {
			return // un latido rechazado NO renueva nada
		}
		keep := make([]JobRef, 0, len(b.Running))
		for _, ref := range b.Running {
			if s.State.Holds(b.NodeID, b.Incarnation, ref) {
				keep = append(keep, ref)
			} else {
				revoke = append(revoke, ref)
			}
		}
		s.Live.Beat(b.NodeID, now, keep)
	}); err != nil {
		s.raftError(w, err, false)
		return
	}
	if ident != nil {
		s.identError(w, ident)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"revoke": revoke})
}

type assignmentView struct {
	JobID   string `json:"job_id"`
	Attempt int    `json:"attempt"`
	Dataset struct {
		ID       string `json:"id"`
		BlobKey  string `json:"blob_key"`
		Checksum string `json:"checksum"`
		Format   string `json:"format"`
		Path     string `json:"path"` // ruta lógica del registro; el contenido se lee de `store` por blob_key
		// Replicas: los store registrados para el blob (STORE.md §9); el worker los prueba primero.
		Replicas []string `json:"replicas,omitempty"`
	} `json:"dataset"`
	Algorithm      string         `json:"algorithm"`
	Params         map[string]any `json:"params"`
	LeaseExpiresAt time.Time      `json:"lease_expires_at"`
}

// workerClaim ENTREGA lo que el líder ya decidió (el scheduler asigna; el worker no
// elige). Devuelve los intentos activos asignados a esta incarnation que el agente aún no
// declara en `running`. Entregar dos veces es inocuo: el agente deduplica por (job, attempt)
// y `started` rechaza un attempt obsoleto. Incluye jobs RUNNING reasignados: no existe
// RUNNING→PENDING, así que mirar solo PENDING los dejaría sin entregar.
func (s *Server) workerClaim(w http.ResponseWriter, r *http.Request) {
	b, ok := s.decodeIdent(w, r)
	if !ok {
		return
	}
	known := make(map[JobRef]bool, len(b.Running))
	for _, ref := range b.Running {
		known[ref] = true
	}
	lease := s.now().Add(s.Settings.Lease)
	var out []assignmentView
	var ident *Error
	if err := s.Rep.Read(r.Context(), func() {
		if ident = s.State.CheckWorker(b.NodeID, b.Incarnation); ident != nil {
			return
		}
		for _, j := range s.State.Jobs() {
			if b.FreeSlots > 0 && len(out) >= b.FreeSlots {
				break
			}
			if !active(j) || j.Attempt < 1 || j.Worker == nil || *j.Worker != b.NodeID || j.WorkerIncarnation != b.Incarnation ||
				known[JobRef{JobID: j.ID, Attempt: j.Attempt}] {
				continue
			}
			a := assignmentView{JobID: j.ID, Attempt: j.Attempt, Algorithm: j.Algorithm, Params: j.Params, LeaseExpiresAt: lease}
			if d, found := s.State.Dataset(j.DatasetID); found {
				a.Dataset.ID, a.Dataset.BlobKey, a.Dataset.Checksum, a.Dataset.Format, a.Dataset.Path = d.ID, d.BlobKey, d.Checksum, d.Format, d.Path
				a.Dataset.Replicas = d.Replicas
			} else {
				a.Dataset.ID = j.DatasetID
			}
			out = append(out, a)
		}
	}); err != nil {
		s.raftError(w, err, false)
		return
	}
	switch {
	case ident != nil:
		s.identError(w, ident)
	case len(out) == 0:
		w.WriteHeader(http.StatusNoContent)
	default:
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"assignments": out})
	}
}

// at interpreta la hora real que reporta el worker (tiempos reales, H4). Vacía = ahora.
func (s *Server) at(w http.ResponseWriter, raw string) (time.Time, bool) {
	if raw == "" {
		return s.now(), true
	}
	t, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		invalid(w, "las fechas deben estar en RFC 3339")
		return time.Time{}, false
	}
	return t.UTC(), true
}

type jobEvent struct {
	NodeID      string `json:"node_id"`
	Incarnation int    `json:"incarnation"`
	Attempt     int    `json:"attempt"`
}

func (e jobEvent) valid() bool { return e.NodeID != "" && e.Incarnation >= 1 && e.Attempt >= 1 }

func (s *Server) jobStarted(w http.ResponseWriter, r *http.Request) {
	var b struct {
		jobEvent
		StartedAt string `json:"started_at"`
	}
	if err := httpx.DecodeJSON(w, r, &b); err != nil || !b.valid() {
		invalid(w, "node_id, incarnation >= 1 y attempt >= 1 son obligatorios")
		return
	}
	at, ok := s.at(w, b.StartedAt)
	if !ok {
		return
	}
	id := r.PathValue("id")
	s.proposeThen(w, r, Started{JobID: id, Attempt: b.Attempt, NodeID: b.NodeID, Incarnation: b.Incarnation, At: at},
		http.StatusOK, func(res Result) any { return res.Job },
		func(Result) { s.Live.Beat(b.NodeID, s.now(), []JobRef{{JobID: id, Attempt: b.Attempt}}) })
}

func (s *Server) jobCommit(w http.ResponseWriter, r *http.Request) {
	var b struct {
		jobEvent
		FinishedAt string         `json:"finished_at"`
		Artifact   Artifact       `json:"artifact"`
		Metrics    map[string]any `json:"metrics"`
	}
	if err := httpx.DecodeJSON(w, r, &b); err != nil || !b.valid() {
		invalid(w, "node_id, incarnation >= 1 y attempt >= 1 son obligatorios")
		return
	}
	if a := b.Artifact; a.Key == "" || a.Checksum == "" || a.Size < 0 || len(a.Replicas) == 0 || tooLong(a.Key, a.Checksum) {
		invalid(w, "artifact exige key, checksum, size >= 0 y al menos una réplica")
		return
	}
	if code, msg := s.replicasProblem(b.Artifact.Replicas, true); code != "" {
		httpx.WriteError(w, http.StatusUnprocessableEntity, code, msg)
		return
	}
	at, ok := s.at(w, b.FinishedAt)
	if !ok {
		return
	}
	s.propose(w, r, Commit{JobID: r.PathValue("id"), Attempt: b.Attempt, NodeID: b.NodeID, Incarnation: b.Incarnation,
		Artifact: b.Artifact, Metrics: b.Metrics, MinReplicas: s.Settings.MinReplicas, At: at}, http.StatusOK, func(res Result) any { return res.Job })
}

func (s *Server) jobFail(w http.ResponseWriter, r *http.Request) {
	var b struct {
		jobEvent
		FinishedAt string `json:"finished_at"`
		ErrorCode  string `json:"error_code"`
		Error      string `json:"error"`
	}
	if err := httpx.DecodeJSON(w, r, &b); err != nil || !b.valid() {
		invalid(w, "node_id, incarnation >= 1 y attempt >= 1 son obligatorios")
		return
	}
	at, ok := s.at(w, b.FinishedAt)
	if !ok {
		return
	}
	s.propose(w, r, Fail{JobID: r.PathValue("id"), Attempt: b.Attempt, NodeID: b.NodeID, Incarnation: b.Incarnation,
		ErrorCode: b.ErrorCode, Error: b.Error, At: at}, http.StatusOK, func(res Result) any { return res.Job })
}

// --- GET /v1/workers (formato v1: hostname, status, cpus_total) ---------------------

type workerView struct {
	Hostname  string  `json:"hostname"`
	Status    string  `json:"status"`
	CPUsTotal float64 `json:"cpus_total"`
}

func (s *Server) listWorkers(w http.ResponseWriter, r *http.Request) {
	want := r.URL.Query().Get("status")
	if want != "" && want != WorkerAlive && want != WorkerDead {
		invalid(w, "status debe ser ALIVE o DEAD")
		return
	}
	s.read(w, r, func() (int, any) {
		out := []workerView{} // [] y no null cuando no hay workers
		for _, x := range s.State.Workers() {
			if want == "" || x.Status == want {
				out = append(out, workerView{Hostname: x.NodeID, Status: x.Status, CPUsTotal: float64(x.CPUs)})
			}
		}
		return http.StatusOK, out
	})
}
