// Package service es el esqueleto común de los procesos Go del nodo (meta,
// store, worker): carga configuración, crea el logger, monta /healthz y sirve
// con apagado ordenado. En los Bloques 2-4 cada proceso añade sus rutas por
// Options.Register; aquí no hay lógica distribuida.
package service

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/John31415/storm/internal/config"
	"github.com/John31415/storm/internal/httpx"
	"github.com/John31415/storm/internal/logx"
)

// Deps es lo que recibe un proceso para registrar sus rutas.
type Deps struct {
	Config config.Config
	Log    *slog.Logger
	Auth   *httpx.Authenticator
	// Getenv es el MISMO acceso al entorno con el que se cargó Config: un proceso no
	// debe leer variables por otra vía (en tests, un mapa).
	Getenv func(string) string
}

type Options struct {
	Component string
	// Register añade las rutas del proceso. Puede ser nil.
	Register func(mux *http.ServeMux, d Deps)
	// Setup arranca el estado del proceso (abrir el WAL, iniciar el nodo Raft...) y
	// registra rutas. Se llama antes de escuchar. Devuelve una función de limpieza
	// que Run invoca DESPUÉS del apagado ordenado del servidor HTTP (así ninguna
	// petición en vuelo usa un nodo ya parado). Puede ser nil.
	Setup func(ctx context.Context, mux *http.ServeMux, d Deps) (cleanup func(), err error)
	// OnListen se llama con la dirección real (útil con puerto 0 en tests).
	OnListen func(net.Addr)
}

// Run ejecuta el proceso hasta que ctx se cancela.
func Run(ctx context.Context, opts Options, getenv func(string) string, stderr io.Writer) error {
	cfg, err := config.Load(opts.Component, getenv)
	if err != nil {
		return fmt.Errorf("configuración inválida: %w", err)
	}
	log := logx.New(stderr, cfg.LogLevel, cfg.NodeID, cfg.Component)
	d := Deps{Config: cfg, Log: log, Getenv: getenv, Auth: httpx.NewAuthenticator(cfg.Tokens.Client, cfg.Tokens.Worker, cfg.Tokens.Node)}

	started := time.Now()
	mux := http.NewServeMux()
	// /healthz solo dice que el proceso está vivo y atiende HTTP. No prueba que el
	// protocolo funcione ni que el estado sea el esperado (m00 §4).
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{
			"status": "ok", "node_id": cfg.NodeID, "component": cfg.Component,
			"uptime_ms": time.Since(started).Milliseconds(),
		})
	})
	if opts.Register != nil {
		opts.Register(mux, d)
	}

	if opts.Setup != nil {
		cleanup, err := opts.Setup(ctx, mux, d)
		if err != nil {
			return fmt.Errorf("arranque de %s: %w", opts.Component, err)
		}
		if cleanup != nil {
			defer cleanup()
		}
	}
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("no se pudo escuchar en %s: %w", cfg.Listen, err)
	}
	log.Info("listening", "addr", ln.Addr().String(), "config", cfg)
	if opts.OnListen != nil {
		opts.OnListen(ln.Addr())
	}
	return httpx.Serve(ctx, ln, httpx.RequestLog(log, mux), log)
}

// Main es el main de cada cmd/*: señales de parada ordenada y código de salida.
func Main(opts Options) {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := Run(ctx, opts, os.Getenv, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, opts.Component+":", err)
		os.Exit(1)
	}
}
