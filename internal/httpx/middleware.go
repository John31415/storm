package httpx

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/John31415/storm/internal/ids"
	"github.com/John31415/storm/internal/logx"
)

// HeaderRequestID viaja entre procesos para unir sus logs en una historia.
const HeaderRequestID = "X-Request-Id"

type ridKey struct{}

// RequestIDFrom devuelve el request id del contexto.
func RequestIDFrom(ctx context.Context) string {
	s, _ := ctx.Value(ridKey{}).(string)
	return s
}

// WithRequestID guarda un request id en el contexto (lo usa el cliente al propagar).
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, ridKey{}, id)
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

// RequestLog asigna (o hereda) el request id, lo devuelve en la respuesta,
// deja un logger con request_id en el contexto y registra cada petición.
func RequestLog(log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get(HeaderRequestID)
		if id == "" {
			id = ids.NewRequestID()
		}
		w.Header().Set(HeaderRequestID, id)
		l := log.With(logx.KeyRequestID, id)
		ctx := logx.WithLogger(WithRequestID(r.Context(), id), l)
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		next.ServeHTTP(rec, r.WithContext(ctx))
		l.Info("http_request", "method", r.Method, "path", r.URL.Path,
			"status", rec.status, "duration_ms", time.Since(start).Milliseconds())
	})
}
