package httpx

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func protected(t *testing.T, roles ...Role) http.Handler {
	t.Helper()
	a := NewAuthenticator("tc", "tw", "tn")
	return a.Require(roles...)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		role, _ := RoleFrom(r.Context())
		WriteJSON(w, 200, map[string]string{"role": string(role)})
	}))
}

func call(h http.Handler, token string) *httptest.ResponseRecorder {
	req := httptest.NewRequest("GET", "/x", nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestAuthMatrix(t *testing.T) {
	h := protected(t, RoleClient, RoleNode)
	cases := []struct {
		token string
		want  int
	}{
		{"", 401}, {"mala", 401}, {"tc", 200}, {"tn", 200}, {"tw", 403},
	}
	for _, c := range cases {
		if got := call(h, c.token).Code; got != c.want {
			t.Errorf("token %q: %d, quería %d", c.token, got, c.want)
		}
	}
}

func TestEmptyConfiguredTokenNeverAuthenticates(t *testing.T) {
	a := NewAuthenticator("", "tw", "tn")
	req := httptest.NewRequest("GET", "/x", nil)
	req.Header.Set("Authorization", "Bearer ")
	if _, ok := a.RoleOf(req); ok {
		t.Fatal("un token vacío no debe autenticar")
	}
}

func TestErrorBodyHasContractShape(t *testing.T) {
	body := call(protected(t, RoleClient), "").Body.String()
	if !strings.Contains(body, `"error":"unauthenticated"`) || !strings.Contains(body, `"detail"`) {
		t.Fatalf("formato inesperado: %s", body)
	}
}

func TestRequestIDIsGeneratedInheritedAndLogged(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&buf, nil))
	h := RequestLog(log, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if RequestIDFrom(r.Context()) == "" {
			t.Error("request id ausente en el contexto")
		}
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/x", nil))
	if !strings.HasPrefix(rec.Header().Get(HeaderRequestID), "req-") {
		t.Fatal("debía generarse un request id")
	}
	req := httptest.NewRequest("GET", "/x", nil)
	req.Header.Set(HeaderRequestID, "req-heredado")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Header().Get(HeaderRequestID) != "req-heredado" {
		t.Fatal("debía conservar el request id recibido")
	}
	if !strings.Contains(buf.String(), `"request_id":"req-heredado"`) {
		t.Fatalf("el log debe llevar el request id: %s", buf.String())
	}
}

func TestClientPropagatesTokenAndRequestIDAndDecodesAPIError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secreto" || r.Header.Get(HeaderRequestID) != "req-7" {
			WriteError(w, 400, "mal_cliente", "cabeceras")
			return
		}
		if r.URL.Path == "/falla" {
			WriteError(w, 409, "stale_attempt", "attempt viejo")
			return
		}
		WriteJSON(w, 200, map[string]int{"n": 1})
	}))
	defer srv.Close()
	c := NewClient(time.Second, "secreto")
	ctx := WithRequestID(context.Background(), "req-7")

	var out map[string]int
	if err := c.Do(ctx, "GET", srv.URL+"/ok", nil, &out); err != nil || out["n"] != 1 {
		t.Fatalf("respuesta inesperada: %v %v", out, err)
	}
	var api *APIError
	err := c.Do(ctx, "POST", srv.URL+"/falla", map[string]int{"a": 1}, nil)
	if !errors.As(err, &api) || api.Status != 409 || api.Code != "stale_attempt" {
		t.Fatalf("error inesperado: %v", err)
	}
}

func TestClientTimeoutIsExplicitAndEnforced(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("NewClient(0) debía fallar")
		}
	}()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
	}))
	defer srv.Close()
	if err := NewClient(20*time.Millisecond, "").Do(context.Background(), "GET", srv.URL, nil, nil); err == nil {
		t.Fatal("debía agotar el timeout")
	}
	NewClient(0, "")
}
