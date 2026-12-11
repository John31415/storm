// Comando nodeinit: arrancará los cuatro procesos del nodo (meta, store, worker,
// api) sin reinicio automático por defecto. Es un marcador hasta el paso 6 del
// Bloque 1; por ahora solo valida el entorno y espera una señal.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/John31415/storm/internal/config"
	"github.com/John31415/storm/internal/logx"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	cfg, err := config.Load(config.NodeInit, os.Getenv)
	if err != nil {
		fmt.Fprintln(os.Stderr, "nodeinit:", err)
		os.Exit(1)
	}
	log := logx.New(os.Stderr, cfg.LogLevel, cfg.NodeID, cfg.Component)
	log.Info("nodeinit_placeholder", "detail", "el supervisor de procesos llega en el paso 6")
	<-ctx.Done()
}
