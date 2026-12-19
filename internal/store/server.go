package store

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/John31415/storm/internal/clock"
	"github.com/John31415/storm/internal/httpx"
)

// Server expone el núcleo por HTTP (PROTOCOLO §6 + docs/STORE.md §8).
//
//	PUT    /v1/blobs/{key...}   X-Checksum, cuerpo binario       201 | 200 | 409 | 422 | 413
//	GET    /v1/blobs/{key...}   (HEAD solo cabeceras)            200 | 404 | 500 blob_corrupt
//	DELETE /v1/blobs/{key...}   X-Checksum, rol node             204 | 404 | 409
//	POST   /v1/pull/{key...}    {from,checksum}, rol node        201 | 200 | 409 | 422 | 502
//	GET    /v1/inventory        ?prefix=, rol node               200
type Server struct {
	Store     *Store
	Auth      *httpx.Authenticator
	Self      string
	Peers     map[string]string // node_id -> host:puerto de cada store (STORM_STORE_PEERS)
	NodeToken string            // token con el que este store habla con otros store (pull)
	Transfer  time.Duration
	MaxBlob   int64
	Clock     clock.Clock
	Log       *slog.Logger
}

const headerChecksum = "X-Checksum"

func (s *Server) Register(mux *http.ServeMux) {
	anyRole := s.Auth.Require(httpx.RoleClient, httpx.RoleWorker, httpx.RoleNode)
	node := s.Auth.Require(httpx.RoleNode)
	mux.Handle("PUT /v1/blobs/{key...}", anyRole(http.HandlerFunc(s.put)))
	mux.Handle("GET /v1/blobs/{key...}", anyRole(http.HandlerFunc(s.get))) // GET también atiende HEAD
	mux.Handle("DELETE /v1/blobs/{key...}", node(http.HandlerFunc(s.del)))
	mux.Handle("POST /v1/pull/{key...}", node(http.HandlerFunc(s.pull)))
	mux.Handle("GET /v1/inventory", node(http.HandlerFunc(s.inventory)))
}

// allowed implementa la matriz de roles de docs/STORE.md §8: el worker escribe modelos y lee
// datasets y modelos; el cliente (api) escribe datasets y lee datasets y modelos; node todo.
func allowed(role httpx.Role, write bool, key string) bool {
	ds, md := strings.HasPrefix(key, "datasets/"), strings.HasPrefix(key, "models/")
	switch role {
	case httpx.RoleNode:
		return true
	case httpx.RoleWorker:
		if write {
			return md
		}
		return ds || md
	case httpx.RoleClient:
		if write {
			return ds
		}
		return ds || md
	}
	return false
}

// gate valida la clave y el permiso del rol. Devuelve false tras responder el error.
func (s *Server) gate(w http.ResponseWriter, r *http.Request, write bool) (string, bool) {
	key := r.PathValue("key")
	if !ValidKey(key) {
		httpx.WriteError(w, http.StatusUnprocessableEntity, "validation_error", "clave de blob inválida")
		return "", false
	}
	role, _ := httpx.RoleFrom(r.Context())
	if !allowed(role, write, key) {
		httpx.WriteError(w, http.StatusForbidden, "forbidden", "el rol "+string(role)+" no puede acceder a "+key)
		return "", false
	}
	return key, true
}

func (s *Server) fail(w http.ResponseWriter, r *http.Request, key string, err error) {
	var tooBig *http.MaxBytesError
	switch {
	case errors.As(err, &tooBig):
		httpx.WriteError(w, http.StatusRequestEntityTooLarge, "blob_too_large", "el blob supera el tope de "+strconv.FormatInt(s.MaxBlob, 10)+" bytes")
	case errors.Is(err, ErrInvalidKey):
		httpx.WriteError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
	case errors.Is(err, ErrNotFound):
		httpx.WriteError(w, http.StatusNotFound, "blob_not_found", key)
	case errors.Is(err, ErrConflict):
		httpx.WriteError(w, http.StatusConflict, "blob_conflict", err.Error())
	case errors.Is(err, ErrChecksumMismatch):
		httpx.WriteError(w, http.StatusUnprocessableEntity, "checksum_mismatch", err.Error())
	case errors.Is(err, ErrCorrupt):
		s.Log.Error("blob_corrupt", "key", key, "path", r.URL.Path)
		httpx.WriteError(w, http.StatusInternalServerError, "blob_corrupt", "el blob en disco no coincide con su checksum; apartado")
	default:
		s.Log.Error("store_internal_error", "key", key, "error", err.Error())
		httpx.WriteError(w, http.StatusInternalServerError, "internal_error", err.Error())
	}
}

func (s *Server) put(w http.ResponseWriter, r *http.Request) {
	key, ok := s.gate(w, r, true)
	if !ok {
		return
	}
	sum := r.Header.Get(headerChecksum)
	if sum == "" {
		httpx.WriteError(w, http.StatusUnprocessableEntity, "validation_error", "falta la cabecera X-Checksum")
		return
	}
	// ReadTimeout del servidor (30 s) es para peticiones de control: una transferencia grande
	// recibe su propio plazo.
	_ = http.NewResponseController(w).SetReadDeadline(s.Clock.Now().Add(s.Transfer))
	r.Body = http.MaxBytesReader(w, r.Body, s.MaxBlob)
	created, err := s.Store.Put(key, sum, r.Body)
	if err != nil {
		s.fail(w, r, key, err)
		return
	}
	info, err := s.Store.Stat(key)
	if err != nil {
		s.fail(w, r, key, err)
		return
	}
	w.Header().Set(headerChecksum, info.Checksum)
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	s.Log.Info("blob_put", "key", key, "size", info.Size, "created", created)
	httpx.WriteJSON(w, status, info)
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	key, ok := s.gate(w, r, false)
	if !ok {
		return
	}
	if r.Method == http.MethodHead { // solo cabecera: no recalcula el cuerpo
		info, err := s.Store.Stat(key)
		if err != nil {
			s.fail(w, r, key, err)
			return
		}
		w.Header().Set(headerChecksum, info.Checksum)
		w.Header().Set("Content-Length", strconv.FormatInt(info.Size, 10))
		w.WriteHeader(http.StatusOK)
		return
	}
	rc, info, err := s.Store.Get(key)
	if err != nil {
		s.fail(w, r, key, err)
		return
	}
	defer rc.Close()
	w.Header().Set(headerChecksum, info.Checksum)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(info.Size, 10))
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, rc)
}

func (s *Server) del(w http.ResponseWriter, r *http.Request) {
	key, ok := s.gate(w, r, true)
	if !ok {
		return
	}
	sum := r.Header.Get(headerChecksum)
	if sum == "" {
		httpx.WriteError(w, http.StatusUnprocessableEntity, "validation_error", "falta la cabecera X-Checksum")
		return
	}
	if err := s.Store.Delete(key, sum); err != nil {
		s.fail(w, r, key, err)
		return
	}
	s.Log.Info("blob_deleted", "key", key)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) inventory(w http.ResponseWriter, r *http.Request) {
	entries, err := s.Store.Inventory(r.URL.Query().Get("prefix"))
	if err != nil {
		s.fail(w, r, "", err)
		return
	}
	if entries == nil {
		entries = []Entry{}
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"node_id": s.Self, "blobs": entries})
}

type pullReq struct {
	From     string `json:"from"`
	Checksum string `json:"checksum"`
}

// pull descarga el blob de otro store (reparación, docs/STORE.md §10). El checksum esperado lo
// decide quien pide (el líder de meta); Put lo verifica sobre los bytes recibidos, así que un
// origen corrupto o equivocado nunca deja un blob en este store.
func (s *Server) pull(w http.ResponseWriter, r *http.Request) {
	key, ok := s.gate(w, r, true)
	if !ok {
		return
	}
	var in pullReq
	if err := httpx.DecodeJSON(w, r, &in); err != nil {
		httpx.WriteError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	addr, known := s.Peers[in.From]
	if !known || in.From == s.Self {
		httpx.WriteError(w, http.StatusUnprocessableEntity, "validation_error", "origen desconocido o igual a este nodo: "+in.From)
		return
	}
	if !sumRe.MatchString(in.Checksum) {
		httpx.WriteError(w, http.StatusUnprocessableEntity, "validation_error", "checksum inválido")
		return
	}
	if info, err := s.Store.Stat(key); err == nil {
		if info.Checksum == in.Checksum {
			httpx.WriteJSON(w, http.StatusOK, info)
			return
		}
		httpx.WriteError(w, http.StatusConflict, "blob_conflict", "la clave existe con otro contenido")
		return
	} else if !errors.Is(err, ErrNotFound) {
		s.fail(w, r, key, err)
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, "http://"+addr+"/v1/blobs/"+key, nil)
	if err != nil {
		s.fail(w, r, key, err)
		return
	}
	req.Header.Set("Authorization", "Bearer "+s.NodeToken)
	req.Header.Set(httpx.HeaderRequestID, httpx.RequestIDFrom(r.Context()))
	resp, err := (&http.Client{Timeout: s.Transfer}).Do(req)
	if err != nil {
		httpx.WriteError(w, http.StatusBadGateway, "source_unavailable", "no se pudo leer de "+in.From+": "+err.Error())
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		httpx.WriteError(w, http.StatusBadGateway, "source_unavailable", in.From+" respondió "+strconv.Itoa(resp.StatusCode))
		return
	}
	created, err := s.Store.Put(key, in.Checksum, io.LimitReader(resp.Body, s.MaxBlob+1))
	if err != nil {
		s.fail(w, r, key, err)
		return
	}
	info, err := s.Store.Stat(key)
	if err != nil {
		s.fail(w, r, key, err)
		return
	}
	s.Log.Info("blob_pulled", "key", key, "from", in.From, "size", info.Size, "created", created)
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	httpx.WriteJSON(w, status, info)
}
