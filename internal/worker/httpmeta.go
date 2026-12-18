package worker

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/John31415/storm/internal/httpx"
)

// HTTPMeta implementa Meta sobre PROTOCOLO §5. Recibe la lista ORDENADA de endpoints de
// meta (host:puerto); recuerda el último que respondió con autoridad (el líder).
//
// Reglas [Decisión]:
//   - 503 not_leader / node_unavailable o un error de red ⇒ se prueba el SIGUIENTE endpoint.
//     (httpx.Client no expone la cabecera X-Storm-Leader, así que no se usa la pista.)
//   - 503 no_quorum ⇒ se devuelve tal cual: hay un líder sin mayoría, probar otros solo
//     obtendría not_leader. Para el agente es «resultado desconocido» (5xx): reintenta.
//   - cualquier 4xx ⇒ respuesta autoritativa: se devuelve como *Error y no se reintenta.
//
// Cada intento por endpoint tiene el timeout del httpx.Client (STORM_WORKER_RPC_TIMEOUT_MS).
type HTTPMeta struct {
	Endpoints []string
	Client    *httpx.Client

	mu   sync.Mutex
	last int
}

func (h *HTTPMeta) do(ctx context.Context, method, path string, in, out any) error {
	n := len(h.Endpoints)
	if n == 0 {
		return errors.New("sin endpoints de meta")
	}
	h.mu.Lock()
	start := h.last
	h.mu.Unlock()
	var lastErr error
	for i := 0; i < n; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		idx := (start + i) % n
		err := h.Client.Do(ctx, method, "http://"+h.Endpoints[idx]+path, in, out)
		if err == nil {
			h.remember(idx)
			return nil
		}
		var ae *httpx.APIError
		if !errors.As(err, &ae) {
			lastErr = err // red: timeout, conexión rechazada...
			continue
		}
		e := &Error{Status: ae.Status, Code: ae.Code}
		switch {
		case ae.Status == http.StatusServiceUnavailable && (ae.Code == "not_leader" || ae.Code == "node_unavailable"):
			lastErr = e
		case ae.Status == http.StatusServiceUnavailable: // no_quorum, etc.
			h.remember(idx)
			return e
		default:
			h.remember(idx)
			return e
		}
	}
	return lastErr
}

func (h *HTTPMeta) remember(i int) {
	h.mu.Lock()
	h.last = i
	h.mu.Unlock()
}

func rfc(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

func (h *HTTPMeta) Register(ctx context.Context, r RegisterReq) (RegisterResp, error) {
	var out struct {
		Incarnation uint64 `json:"incarnation"`
		HeartbeatMS int    `json:"heartbeat_ms"`
		LeaseMS     int    `json:"lease_ms"`
	}
	err := h.do(ctx, http.MethodPost, "/v1/workers/register", map[string]any{
		"node_id": r.NodeID, "addr": r.Addr, "cpus": r.CPUs, "slots": r.Slots, "nonce": r.Nonce}, &out)
	return RegisterResp{Incarnation: out.Incarnation, HeartbeatMS: out.HeartbeatMS, LeaseMS: out.LeaseMS}, err
}

func nonNil(r []Ref) []Ref {
	if r == nil {
		return []Ref{}
	}
	return r
}

func (h *HTTPMeta) Heartbeat(ctx context.Context, node string, inc uint64, running []Ref) ([]Ref, error) {
	var out struct {
		Revoke []Ref `json:"revoke"`
	}
	err := h.do(ctx, http.MethodPost, "/v1/workers/heartbeat", map[string]any{
		"node_id": node, "incarnation": inc, "running": nonNil(running)}, &out)
	return out.Revoke, err
}

func (h *HTTPMeta) Claim(ctx context.Context, node string, inc uint64, free int, running []Ref) ([]Assignment, error) {
	var out struct {
		Assignments []Assignment `json:"assignments"`
	}
	err := h.do(ctx, http.MethodPost, "/v1/workers/claim", map[string]any{
		"node_id": node, "incarnation": inc, "free_slots": free, "running": nonNil(running)}, &out)
	return out.Assignments, err // 204 ⇒ cuerpo vacío ⇒ ninguna
}

func (h *HTTPMeta) Started(ctx context.Context, ref Ref, node string, inc uint64, at time.Time) error {
	return h.do(ctx, http.MethodPost, fmt.Sprintf("/v1/jobs/%s/started", ref.JobID), map[string]any{
		"node_id": node, "incarnation": inc, "attempt": ref.Attempt, "started_at": rfc(at)}, nil)
}

func (h *HTTPMeta) Commit(ctx context.Context, ref Ref, node string, inc uint64, at time.Time, a Artifact, metrics map[string]any) error {
	return h.do(ctx, http.MethodPost, fmt.Sprintf("/v1/jobs/%s/commit", ref.JobID), map[string]any{
		"node_id": node, "incarnation": inc, "attempt": ref.Attempt, "finished_at": rfc(at),
		"artifact": a, "metrics": metrics}, nil)
}

func (h *HTTPMeta) Fail(ctx context.Context, ref Ref, node string, inc uint64, at time.Time, code, msg string) error {
	return h.do(ctx, http.MethodPost, fmt.Sprintf("/v1/jobs/%s/fail", ref.JobID), map[string]any{
		"node_id": node, "incarnation": inc, "attempt": ref.Attempt, "finished_at": rfc(at),
		"error_code": code, "error": msg}, nil)
}
