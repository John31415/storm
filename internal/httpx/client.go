package httpx

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/John31415/storm/internal/ids"
)

// APIError es un error de la aplicación recibido del otro extremo.
type APIError struct {
	Status int
	Code   string
	Detail string
}

func (e *APIError) Error() string { return fmt.Sprintf("%d %s: %s", e.Status, e.Code, e.Detail) }

// Client llama a otros procesos de STORM con un token de rol y un timeout
// explícito. Un timeout es evidencia de cuánto esperó el cliente, no prueba de
// que el servidor haya muerto (m00 «Detente y predice»).
type Client struct {
	token string
	http  *http.Client
}

// NewClient exige un timeout > 0: no hay valor por defecto silencioso.
func NewClient(timeout time.Duration, token string) *Client {
	if timeout <= 0 {
		panic("httpx: el timeout del cliente debe ser explícito y > 0")
	}
	return &Client{token: token, http: &http.Client{Timeout: timeout}}
}

// Do envía `in` como JSON (si no es nil) y decodifica la respuesta en `out`
// (si no es nil). Propaga el request id del contexto, o crea uno.
func (c *Client) Do(ctx context.Context, method, url string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return err
	}
	rid := RequestIDFrom(ctx)
	if rid == "" {
		rid = ids.NewRequestID()
	}
	req.Header.Set(HeaderRequestID, rid)
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, MaxBodyBytes))
	if err != nil {
		return err
	}
	if resp.StatusCode >= 400 {
		var eb ErrorBody
		if json.Unmarshal(data, &eb) != nil || eb.Error == "" {
			eb = ErrorBody{Error: "http_error", Detail: string(data)}
		}
		return &APIError{Status: resp.StatusCode, Code: eb.Error, Detail: eb.Detail}
	}
	if out != nil && len(data) > 0 {
		return json.Unmarshal(data, out)
	}
	return nil
}
