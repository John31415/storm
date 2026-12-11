// Package config carga la configuración de un proceso SOLO desde el entorno.
// Ninguna dirección, puerto, token ni ruta vive en constantes del código
// (m00 §11): así un experimento se reproduce con su entorno y nada más.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"regexp"
	"strings"
)

// Componentes del nodo.
const (
	Meta     = "meta"
	Store    = "store"
	Worker   = "worker"
	NodeInit = "nodeinit"
)

var defaultListen = map[string]string{
	Meta: ":7001", Store: ":7002", Worker: ":7003", NodeInit: "",
}

var nodeIDRe = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)

// Tokens son los secretos por rol (PROTOCOLO §2). Nunca se registran en logs.
type Tokens struct{ Client, Worker, Node string }

// LogValue oculta los tokens si alguien registra la estructura por error.
func (Tokens) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type Config struct {
	NodeID     string
	Component  string
	Listen     string            // host:puerto donde escucha este proceso
	DataDir    string            // WAL, snapshots y blobs locales
	LogLevel   string            // debug|info|warn|error
	MetaPeers  map[string]string // node_id -> host:puerto de cada meta
	StorePeers map[string]string
	Tokens     Tokens
}

// LogValue: campos no secretos, para registrar la configuración efectiva.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("listen", c.Listen), slog.String("data_dir", c.DataDir),
		slog.Int("meta_peers", len(c.MetaPeers)), slog.Int("store_peers", len(c.StorePeers)),
		slog.String("log_level", c.LogLevel),
	)
}

// ParsePeers interpreta "n1=host:7001,n2=host2:7001".
func ParsePeers(raw string) (map[string]string, error) {
	peers := map[string]string{}
	if strings.TrimSpace(raw) == "" {
		return peers, nil
	}
	for _, item := range strings.Split(raw, ",") {
		id, addr, ok := strings.Cut(strings.TrimSpace(item), "=")
		if !ok || !nodeIDRe.MatchString(id) {
			return nil, fmt.Errorf("par inválido %q: se espera node_id=host:puerto", item)
		}
		if _, _, err := net.SplitHostPort(addr); err != nil {
			return nil, fmt.Errorf("dirección inválida para %s: %q", id, addr)
		}
		if _, dup := peers[id]; dup {
			return nil, fmt.Errorf("node_id repetido: %s", id)
		}
		peers[id] = addr
	}
	return peers, nil
}

// Load lee y valida el entorno para `component`. Devuelve TODOS los errores
// a la vez (errors.Join) para que arrancar mal no sea un juego de adivinar.
func Load(component string, getenv func(string) string) (Config, error) {
	get := func(key, def string) string {
		if v := strings.TrimSpace(getenv(key)); v != "" {
			return v
		}
		return def
	}
	var errs []error
	fail := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }

	def, known := defaultListen[component]
	if !known {
		return Config{}, fmt.Errorf("componente desconocido: %q", component)
	}
	c := Config{
		Component: component,
		NodeID:    get("STORM_NODE_ID", ""),
		Listen:    get("STORM_LISTEN", def),
		DataDir:   get("STORM_DATA_DIR", "/data"),
		LogLevel:  get("STORM_LOG_LEVEL", "info"),
		Tokens: Tokens{
			Client: get("STORM_TOKEN_CLIENT", ""),
			Worker: get("STORM_TOKEN_WORKER", ""),
			Node:   get("STORM_TOKEN_NODE", ""),
		},
	}
	var err error
	if c.MetaPeers, err = ParsePeers(getenv("STORM_META_PEERS")); err != nil {
		fail("STORM_META_PEERS: %v", err)
	}
	if c.StorePeers, err = ParsePeers(getenv("STORM_STORE_PEERS")); err != nil {
		fail("STORM_STORE_PEERS: %v", err)
	}
	if !nodeIDRe.MatchString(c.NodeID) {
		fail("STORM_NODE_ID inválido o ausente: %q (se espera p. ej. n1)", c.NodeID)
	}
	if c.Listen != "" {
		if _, _, err := net.SplitHostPort(c.Listen); err != nil {
			fail("STORM_LISTEN inválido: %q", c.Listen)
		}
	}
	need := func(name, v string) {
		if v == "" {
			fail("%s es obligatorio para %s", name, component)
		}
	}
	switch component {
	case Meta:
		need("STORM_TOKEN_CLIENT", c.Tokens.Client)
		need("STORM_TOKEN_WORKER", c.Tokens.Worker)
		need("STORM_TOKEN_NODE", c.Tokens.Node)
		if _, ok := c.MetaPeers[c.NodeID]; !ok {
			fail("STORM_META_PEERS debe incluir a este nodo (%s)", c.NodeID)
		}
	case Store:
		need("STORM_TOKEN_CLIENT", c.Tokens.Client)
		need("STORM_TOKEN_WORKER", c.Tokens.Worker)
		need("STORM_TOKEN_NODE", c.Tokens.Node)
		if _, ok := c.StorePeers[c.NodeID]; !ok {
			fail("STORM_STORE_PEERS debe incluir a este nodo (%s)", c.NodeID)
		}
	case Worker:
		need("STORM_TOKEN_WORKER", c.Tokens.Worker)
		if len(c.MetaPeers) == 0 {
			fail("STORM_META_PEERS es obligatorio para worker")
		}
	}
	if len(errs) > 0 {
		return Config{}, errors.Join(errs...)
	}
	return c, nil
}
