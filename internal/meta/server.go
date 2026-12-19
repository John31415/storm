package meta

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/John31415/storm/internal/clock"
	"github.com/John31415/storm/internal/httpx"
	"github.com/John31415/storm/internal/raft"
)

// Server expone PROTOCOLO §4 (rol client) sobre una Replica. Las respuestas
// reproducen el contrato v1; los campos nuevos son aditivos.
type Server struct {
	Rep   Replica
	State *State            // el MISMO estado que Raft aplica; solo se lee dentro de Replica.Read
	Self  string            // node_id de esta réplica
	Addrs map[string]string // node_id -> host:puerto de cada meta (para la pista de líder)
	Clock clock.Clock
	Log   *slog.Logger

	// Bloque 3 (docs/WORKERS.md). Settings.MaxQueue = 0 significa sin tope (tests y
	// herramientas); cmd/meta siempre lo fija. Live es la memoria del líder (D-1) y debe ser
	// la MISMA que usa el Scheduler.
	Settings WorkerSettings
	Live     *Liveness
}

// Register monta las rutas. auth debe conocer el token de rol client.
func (s *Server) Register(mux *http.ServeMux, auth *httpx.Authenticator) {
	if s.Settings.Heartbeat == 0 {
		s.Settings.Heartbeat = DefaultWorkerSettings().Heartbeat
	}
	if s.Settings.Lease == 0 {
		s.Settings.Lease = DefaultWorkerSettings().Lease
	}
	if s.Live == nil {
		s.Live = NewLiveness()
	}
	s.registerWorkerRoutes(mux, auth)
	c := auth.Require(httpx.RoleClient)
	h := func(f http.HandlerFunc) http.Handler { return c(f) }
	mux.Handle("POST /v1/datasets", h(s.createDataset))
	mux.Handle("GET /v1/datasets", h(s.listDatasets))
	mux.Handle("GET /v1/datasets/{id}", h(s.getDataset))
	mux.Handle("POST /v1/jobs", h(s.createJob))
	mux.Handle("GET /v1/jobs", h(s.listJobs))
	mux.Handle("GET /v1/jobs/{id}", h(s.getJob))
	mux.Handle("GET /v1/models", h(s.listModels))
	mux.Handle("GET /v1/models/{id}", h(s.getModel))
	mux.Handle("POST /v1/models/{id}/activate", h(s.activate))
	mux.Handle("GET /v1/workers", h(s.listWorkers))
	mux.Handle("GET /v1/status", h(s.status))
}

// --- errores -------------------------------------------------------------------

func statusOf(code string) int {
	switch code {
	case CodeDatasetNotFound, CodeJobNotFound, CodeModelNotFound, CodeWorkerNotFound:
		return http.StatusNotFound
	case CodeDatasetAlreadyExists, CodeJobIDConflict, CodeStaleAttempt, CodeJobAlreadyTerminal, CodeInvalidTransition,
		CodeStaleIncarnation, CodeWorkerNotAlive, CodeReplicasConflict:
		return http.StatusConflict
	case CodeInvalidCommand, CodeInsufficientReplicas:
		return http.StatusUnprocessableEntity
	case CodeQueueFull:
		return http.StatusServiceUnavailable
	}
	return http.StatusInternalServerError
}

func (s *Server) notLeader(w http.ResponseWriter) {
	st := s.Rep.Status()
	body := map[string]any{"error": "not_leader", "detail": "esta réplica no es el líder", "leader": nil}
	if addr, ok := s.Addrs[st.LeaderID]; ok && st.LeaderID != "" {
		body["leader"] = map[string]string{"node_id": st.LeaderID, "addr": addr}
		w.Header().Set("X-Storm-Leader", addr)
	}
	httpx.WriteJSON(w, http.StatusServiceUnavailable, body)
}

// raftError traduce un error de Raft. proposed indica que era una escritura: si
// además el error es ErrLeadershipLost/ErrTimeout/contexto, el resultado es
// DESCONOCIDO y se declara en la respuesta (RAFT.md §11).
func (s *Server) raftError(w http.ResponseWriter, err error, proposed bool) {
	unknown := map[string]any{"error": "no_quorum", "detail": "sin mayoría disponible; reintente"}
	switch {
	case errors.Is(err, raft.ErrNotLeader):
		s.notLeader(w)
	case errors.Is(err, raft.ErrLeadershipLost), errors.Is(err, raft.ErrTimeout),
		errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		if proposed {
			unknown["detail"] = "sin confirmación de mayoría: la operación PUEDE haberse aplicado; reintente con el mismo id"
			unknown["outcome"] = "unknown"
		}
		httpx.WriteJSON(w, http.StatusServiceUnavailable, unknown)
	case errors.Is(err, raft.ErrNotReady):
		httpx.WriteJSON(w, http.StatusServiceUnavailable, unknown)
	case errors.Is(err, raft.ErrTooLarge):
		httpx.WriteError(w, http.StatusRequestEntityTooLarge, "command_too_large", err.Error())
	case errors.Is(err, raft.ErrStopped), errors.Is(err, raft.ErrHalted):
		httpx.WriteError(w, http.StatusServiceUnavailable, "node_unavailable", err.Error())
	default:
		s.Log.Error("raft_error_inesperado", "error", err.Error())
		httpx.WriteError(w, http.StatusInternalServerError, "internal_error", "error interno")
	}
}

// --- escritura -----------------------------------------------------------------

// propose replica cmd y escribe la respuesta. entity extrae del Result lo que se
// devuelve; created es el código si la operación es nueva (200 si ya estaba aplicada).
func (s *Server) propose(w http.ResponseWriter, r *http.Request, cmd any, created int, entity func(Result) any) {
	s.proposeThen(w, r, cmd, created, entity, nil)
}

// proposeThen es propose con un gancho que se ejecuta si el comando se aceptó (fuera del
// cerrojo de Raft), p. ej. para renovar la liveness del worker que lo envió.
func (s *Server) proposeThen(w http.ResponseWriter, r *http.Request, cmd any, created int, entity func(Result) any, after func(Result)) {
	data, err := Encode(cmd)
	if err != nil {
		httpx.WriteError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	v, err := s.Rep.Propose(r.Context(), data)
	if err != nil {
		s.raftError(w, err, true)
		return
	}
	res, ok := v.(Result)
	if !ok {
		httpx.WriteError(w, http.StatusInternalServerError, "internal_error", "resultado inesperado de la máquina de estados")
		return
	}
	if res.Err != nil {
		httpx.WriteError(w, statusOf(res.Err.Code), res.Err.Code, res.Err.Detail)
		return
	}
	if after != nil {
		after(res)
	}
	status := created
	if res.Existing {
		status = http.StatusOK
	}
	httpx.WriteJSON(w, status, entity(res))
}

func (s *Server) now() time.Time { return s.Clock.Now().UTC() }

func invalid(w http.ResponseWriter, detail string) {
	httpx.WriteError(w, http.StatusUnprocessableEntity, "validation_error", detail)
}

func tooLong(vals ...string) bool {
	for _, v := range vals {
		if len(v) > 256 {
			return true
		}
	}
	return false
}

func (s *Server) createDataset(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID        string   `json:"id"`
		Name      string   `json:"name"`
		Path      string   `json:"path"`
		Format    string   `json:"format"`
		SizeBytes int64    `json:"size_bytes"`
		Checksum  string   `json:"checksum"`
		BlobKey   string   `json:"blob_key"`
		Replicas  []string `json:"replicas"`
	}
	if err := httpx.DecodeJSON(w, r, &b); err != nil {
		invalid(w, err.Error())
		return
	}
	switch {
	case b.ID == "" || b.Name == "" || b.Path == "" || b.Format == "":
		invalid(w, "id, name, path y format son obligatorios")
	case b.SizeBytes < 0:
		invalid(w, "size_bytes no puede ser negativo")
	case tooLong(b.ID, b.Name, b.Path, b.Format, b.Checksum, b.BlobKey):
		invalid(w, "un campo supera los 256 caracteres")
	default:
		if code, msg := s.replicasProblem(b.Replicas, b.BlobKey != ""); code != "" {
			httpx.WriteError(w, http.StatusUnprocessableEntity, code, msg)
			return
		}
		s.propose(w, r, CreateDataset{ID: b.ID, Name: b.Name, Path: b.Path, Format: b.Format, SizeBytes: b.SizeBytes,
			Checksum: b.Checksum, BlobKey: b.BlobKey, Replicas: b.Replicas, MinReplicas: s.Settings.MinReplicas, At: s.now()}, http.StatusCreated,
			func(res Result) any { return res.Dataset })
	}
}

func (s *Server) createJob(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID        string         `json:"id"`
		DatasetID string         `json:"dataset_id"`
		Algorithm string         `json:"algorithm"`
		Params    map[string]any `json:"params"`
	}
	if err := httpx.DecodeJSON(w, r, &b); err != nil {
		invalid(w, err.Error())
		return
	}
	switch {
	case b.ID == "" || b.DatasetID == "" || b.Algorithm == "":
		invalid(w, "id, dataset_id y algorithm son obligatorios")
	case tooLong(b.ID, b.DatasetID, b.Algorithm):
		invalid(w, "un campo supera los 256 caracteres")
	default:
		s.propose(w, r, CreateJob{ID: b.ID, DatasetID: b.DatasetID, Algorithm: b.Algorithm, Params: b.Params, MaxQueue: s.Settings.MaxQueue, At: s.now()},
			http.StatusCreated, func(res Result) any { return res.Job })
	}
}

func (s *Server) activate(w http.ResponseWriter, r *http.Request) {
	s.propose(w, r, SetActive{ModelID: r.PathValue("id")}, http.StatusOK, func(res Result) any { return res.Model })
}

// --- lectura -------------------------------------------------------------------

// read sirve una lectura linealizable (ReadIndex). fn corre DENTRO del cerrojo de
// Raft y debe limitarse a copiar datos; la serialización ocurre fuera.
func (s *Server) read(w http.ResponseWriter, r *http.Request, fn func() (int, any)) {
	var status int
	var body any
	if r.URL.Query().Get("consistency") == "stale" { // solo diagnóstico (PROTOCOLO §3)
		s.Rep.ReadStale(func() { status, body = fn() })
		w.Header().Set("X-Storm-Consistency", "stale")
		httpx.WriteJSON(w, status, body)
		return
	}
	if err := s.Rep.Read(r.Context(), func() { status, body = fn() }); err != nil {
		s.raftError(w, err, false)
		return
	}
	httpx.WriteJSON(w, status, body)
}

func nf(code, what string) (int, any) {
	return http.StatusNotFound, httpx.ErrorBody{Error: code, Detail: what}
}

func (s *Server) listDatasets(w http.ResponseWriter, r *http.Request) {
	s.read(w, r, func() (int, any) { return 200, s.State.Datasets() })
}

func (s *Server) getDataset(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.read(w, r, func() (int, any) {
		if d, ok := s.State.Dataset(id); ok {
			return 200, d
		}
		return nf(CodeDatasetNotFound, "dataset "+id)
	})
}

func (s *Server) listJobs(w http.ResponseWriter, r *http.Request) {
	s.read(w, r, func() (int, any) { return 200, s.State.Jobs() })
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.read(w, r, func() (int, any) {
		if j, ok := s.State.Job(id); ok {
			return 200, j
		}
		return nf(CodeJobNotFound, "job "+id)
	})
}

func (s *Server) listModels(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimSpace(r.URL.Query().Get("name"))
	s.read(w, r, func() (int, any) { return 200, s.State.Models(name) })
}

func (s *Server) getModel(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.read(w, r, func() (int, any) {
		if m, ok := s.State.Model(id); ok {
			return 200, m
		}
		return nf(CodeModelNotFound, "modelo "+id)
	})
}

// status es DIAGNÓSTICO, no contrato v1: la vista LOCAL de esta réplica (rol, mandato,
// líder conocido, índices). No es linealizable y no cuesta una ronda de Raft, así que
// sirve para medir elecciones desde fuera sin escribir ni alterar el sistema.
func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	st := s.Rep.Status()
	var leader any
	if addr, ok := s.Addrs[st.LeaderID]; ok && st.LeaderID != "" {
		leader = map[string]string{"node_id": st.LeaderID, "addr": addr}
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"node_id": s.Self, "role": st.State.String(), "term": st.Term, "leader": leader,
		"commit_index": st.CommitIndex, "last_applied": st.LastApplied, "last_index": st.LastIndex, "halted": st.Halted,
		"consistency": "local",
	})
}
