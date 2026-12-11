// Package logx fija el formato de log estructurado de STORM: una línea JSON
// por evento con node_id y component siempre presentes. Los demás campos
// (request_id, job_id, attempt, term, peer, error_code) se añaden cuando existen,
// para poder reconstruir una historia sin depender de relojes (m00 §6).
package logx

import (
	"context"
	"io"
	"log/slog"
	"time"
)

// Claves de campos compartidas por todos los procesos.
const (
	KeyNodeID    = "node_id"
	KeyComponent = "component"
	KeyRequestID = "request_id"
	KeyJobID     = "job_id"
	KeyAttempt   = "attempt"
	KeyTerm      = "term"
	KeyPeer      = "peer"
	KeyErrorCode = "error_code"
)

func rename(groups []string, a slog.Attr) slog.Attr {
	if len(groups) > 0 {
		return a
	}
	switch a.Key {
	case slog.TimeKey:
		return slog.String("ts", a.Value.Time().UTC().Format(time.RFC3339Nano))
	case slog.MessageKey:
		a.Key = "event"
	}
	return a
}

// New crea el logger de un proceso. level: debug|info|warn|error (otro => info).
func New(w io.Writer, level, nodeID, component string) *slog.Logger {
	var lv slog.Level
	if err := lv.UnmarshalText([]byte(level)); err != nil {
		lv = slog.LevelInfo
	}
	h := slog.NewJSONHandler(w, &slog.HandlerOptions{Level: lv, ReplaceAttr: rename})
	return slog.New(h).With(KeyNodeID, nodeID, KeyComponent, component)
}

type ctxKey struct{}

// WithLogger guarda el logger (con sus campos de petición) en el contexto.
func WithLogger(ctx context.Context, l *slog.Logger) context.Context {
	return context.WithValue(ctx, ctxKey{}, l)
}

// From devuelve el logger del contexto, o el de slog por defecto.
func From(ctx context.Context) *slog.Logger {
	if l, ok := ctx.Value(ctxKey{}).(*slog.Logger); ok {
		return l
	}
	return slog.Default()
}
