package nodeinit

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func getOr(getenv func(string) string, key, def string) string {
	if v := strings.TrimSpace(getenv(key)); v != "" {
		return v
	}
	return def
}

// DefaultSpecs define los cuatro procesos de un nodo. Las direcciones de escucha
// se pueden cambiar por entorno (STORM_{META,STORE,WORKER,API}_LISTEN).
func DefaultSpecs(getenv func(string) string) ([]Spec, error) {
	bin := getOr(getenv, "STORM_BIN_DIR", "/usr/local/bin")
	var specs []Spec
	for _, p := range []struct{ name, envKey, def string }{
		{"meta", "STORM_META_LISTEN", ":7001"},
		{"store", "STORM_STORE_LISTEN", ":7002"},
		{"worker", "STORM_WORKER_LISTEN", ":7003"},
	} {
		listen := getOr(getenv, p.envKey, p.def)
		if _, _, err := net.SplitHostPort(listen); err != nil {
			return nil, fmt.Errorf("%s inválido: %q", p.envKey, listen)
		}
		specs = append(specs, Spec{
			Name:   p.name,
			Argv:   []string{filepath.Join(bin, "storm-"+p.name)},
			Env:    []string{"STORM_LISTEN=" + listen},
			Listen: listen,
		})
	}
	apiListen := getOr(getenv, "STORM_API_LISTEN", ":8000")
	host, port, err := net.SplitHostPort(apiListen)
	if err != nil {
		return nil, fmt.Errorf("STORM_API_LISTEN inválido: %q", apiListen)
	}
	if host == "" {
		host = "0.0.0.0"
	}
	specs = append(specs, Spec{
		Name:   "api",
		Argv:   []string{"uvicorn", "storm.api.main:create_node_app", "--factory", "--host", host, "--port", port},
		Listen: apiListen,
	})
	return specs, nil
}

// LoadPolicy lee la política de reinicio. Por defecto NO se reinicia nada.
func LoadPolicy(getenv func(string) string) (Policy, error) {
	p := Policy{Restart: getOr(getenv, "STORM_NODEINIT_RESTART", RestartNever)}
	if p.Restart != RestartNever && p.Restart != RestartOnFailure {
		return p, fmt.Errorf("STORM_NODEINIT_RESTART inválido: %q (never|on-failure)", p.Restart)
	}
	d, err := time.ParseDuration(getOr(getenv, "STORM_NODEINIT_RESTART_DELAY", "1s"))
	if err != nil || d < 0 {
		return p, fmt.Errorf("STORM_NODEINIT_RESTART_DELAY inválido")
	}
	p.Delay = d
	m, err := strconv.Atoi(getOr(getenv, "STORM_NODEINIT_MAX_RESTARTS", "3"))
	if err != nil || m < 0 {
		return p, fmt.Errorf("STORM_NODEINIT_MAX_RESTARTS inválido")
	}
	p.MaxRestarts = m
	return p, nil
}

// Result es el resultado del sondeo de un proceso.
type Result struct {
	Name   string
	OK     bool
	Detail string
}

// Check pregunta /healthz de cada proceso. Solo prueba que el proceso está vivo
// y atiende HTTP; no prueba que el protocolo ni el estado sean correctos.
func Check(ctx context.Context, specs []Spec, timeout time.Duration) []Result {
	client := &http.Client{Timeout: timeout}
	var out []Result
	for _, sp := range specs {
		if sp.Listen == "" {
			continue
		}
		host, port, _ := net.SplitHostPort(sp.Listen)
		if host == "" || host == "0.0.0.0" {
			host = "127.0.0.1"
		}
		url := "http://" + net.JoinHostPort(host, port) + "/healthz"
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		resp, err := client.Do(req)
		switch {
		case err != nil:
			out = append(out, Result{sp.Name, false, err.Error()})
		case resp.StatusCode != http.StatusOK:
			resp.Body.Close()
			out = append(out, Result{sp.Name, false, fmt.Sprintf("HTTP %d", resp.StatusCode)})
		default:
			resp.Body.Close()
			out = append(out, Result{sp.Name, true, "ok"})
		}
	}
	return out
}
