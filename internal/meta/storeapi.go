package meta

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// HTTPStores implementa StoreAPI contra los procesos store con el token del rol node.
type HTTPStores struct {
	Peers       map[string]string // node_id -> host:puerto del store
	Token       string
	RPC         time.Duration // inventario y borrado
	PullTimeout time.Duration // una copia entre store
}

func (h *HTTPStores) do(ctx context.Context, timeout time.Duration, method, node, path string, body []byte, hdr map[string]string) (int, []byte, error) {
	addr, ok := h.Peers[node]
	if !ok {
		return 0, nil, fmt.Errorf("store desconocido: %s", node)
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, "http://"+addr+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+h.Token)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	return resp.StatusCode, b, nil
}

func (h *HTTPStores) Inventory(ctx context.Context, node string) ([]InvEntry, error) {
	st, b, err := h.do(ctx, h.RPC, http.MethodGet, node, "/v1/inventory", nil, nil)
	if err != nil {
		return nil, err
	}
	if st != http.StatusOK {
		return nil, fmt.Errorf("inventario de %s: http %d %s", node, st, strings.TrimSpace(string(b)))
	}
	var out struct {
		Blobs []InvEntry `json:"blobs"`
	}
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, fmt.Errorf("inventario de %s ilegible: %w", node, err)
	}
	return out.Blobs, nil
}

func (h *HTTPStores) Pull(ctx context.Context, target, key, from, checksum string) error {
	body, _ := json.Marshal(map[string]string{"from": from, "checksum": checksum})
	st, b, err := h.do(ctx, h.PullTimeout, http.MethodPost, target, "/v1/pull/"+key, body, map[string]string{"Content-Type": "application/json"})
	if err != nil {
		return err
	}
	if st != http.StatusOK && st != http.StatusCreated {
		return fmt.Errorf("pull %s desde %s: http %d %s", target, from, st, strings.TrimSpace(string(b)))
	}
	return nil
}

// Delete borra el blob con ese checksum; que ya no exista (404) cuenta como éxito.
func (h *HTTPStores) Delete(ctx context.Context, node, key, checksum string) error {
	st, b, err := h.do(ctx, h.RPC, http.MethodDelete, node, "/v1/blobs/"+key, nil, map[string]string{"X-Checksum": checksum})
	if err != nil {
		return err
	}
	if st != http.StatusNoContent && st != http.StatusNotFound {
		return fmt.Errorf("borrar en %s: http %d %s", node, st, strings.TrimSpace(string(b)))
	}
	return nil
}
