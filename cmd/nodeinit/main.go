// Comando storm-nodeinit: PID útil de cada nodo. Arranca y supervisa los cuatro
// procesos (meta, store, worker, api) SIN reiniciarlos por defecto, para que un
// kill sea un fallo real. `storm-nodeinit healthcheck` sondea /healthz de cada uno.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/John31415/storm/internal/config"
	"github.com/John31415/storm/internal/logx"
	"github.com/John31415/storm/internal/nodeinit"
)

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "nodeinit:", err)
	os.Exit(1)
}

func main() {
	specs, err := nodeinit.DefaultSpecs(os.Getenv)
	if err != nil {
		fatal(err)
	}
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		bad := 0
		for _, r := range nodeinit.Check(context.Background(), specs, 2*time.Second) {
			fmt.Printf("%-7s ok=%-5v %s\n", r.Name, r.OK, r.Detail)
			if !r.OK {
				bad++
			}
		}
		if bad > 0 {
			os.Exit(1)
		}
		return
	}

	cfg, err := config.Load(config.NodeInit, os.Getenv)
	if err != nil {
		fatal(err)
	}
	policy, err := nodeinit.LoadPolicy(os.Getenv)
	if err != nil {
		fatal(err)
	}
	log := logx.New(os.Stderr, cfg.LogLevel, cfg.NodeID, cfg.Component)

	// Directorios de datos locales de cada proceso (los crea quien los necesita aquí,
	// porque el volumen llega vacío).
	for _, name := range []string{"meta", "store", "worker", "api"} {
		if err := os.MkdirAll(filepath.Join(cfg.DataDir, name), 0o755); err != nil {
			fatal(err)
		}
	}
	runDir := os.Getenv("STORM_RUN_DIR")
	if runDir == "" {
		runDir = "/run/storm"
	}
	sup := &nodeinit.Supervisor{
		Specs: specs, Policy: policy, RunDir: runDir,
		Grace: 10 * time.Second, PollEvery: 500 * time.Millisecond,
		Log: log, Stdout: os.Stdout, Stderr: os.Stderr,
	}
	log.Info("nodeinit_start", "restart", policy.Restart, "max_restarts", policy.MaxRestarts, "run_dir", runDir)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := sup.Run(ctx); err != nil {
		log.Error("nodeinit_exit", "error", err.Error())
		os.Exit(1)
	}
}
