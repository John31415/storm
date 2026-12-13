package meta

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/John31415/storm/internal/raft"
)

// Settings son los temporizadores de Raft y del transporte, configurables por
// entorno (RAFT.md §6). Los valores por defecto son provisionales y se confirman
// en el entregable 7.
type Settings struct {
	Heartbeat, ElectionMin, ElectionMax     time.Duration
	RPCTimeout, ProposeTimeout, ReadTimeout time.Duration
}

// DefaultSettings devuelve los valores de RAFT.md §6.
func DefaultSettings() Settings {
	return Settings{
		Heartbeat: 100 * time.Millisecond, ElectionMin: 500 * time.Millisecond, ElectionMax: 1000 * time.Millisecond,
		RPCTimeout: 300 * time.Millisecond, ProposeTimeout: 2 * time.Second, ReadTimeout: 2 * time.Second,
	}
}

// LoadSettings lee STORM_META_{HEARTBEAT,ELECTION_MIN,ELECTION_MAX,RPC_TIMEOUT,
// PROPOSE_TIMEOUT,READ_TIMEOUT}_MS. Devuelve TODOS los errores a la vez.
func LoadSettings(getenv func(string) string) (Settings, error) {
	s := DefaultSettings()
	var errs []error
	for _, f := range []struct {
		key string
		dst *time.Duration
	}{
		{"STORM_META_HEARTBEAT_MS", &s.Heartbeat},
		{"STORM_META_ELECTION_MIN_MS", &s.ElectionMin},
		{"STORM_META_ELECTION_MAX_MS", &s.ElectionMax},
		{"STORM_META_RPC_TIMEOUT_MS", &s.RPCTimeout},
		{"STORM_META_PROPOSE_TIMEOUT_MS", &s.ProposeTimeout},
		{"STORM_META_READ_TIMEOUT_MS", &s.ReadTimeout},
	} {
		raw := strings.TrimSpace(getenv(f.key))
		if raw == "" {
			continue
		}
		ms, err := strconv.Atoi(raw)
		if err != nil || ms <= 0 {
			errs = append(errs, fmt.Errorf("%s inválido: %q (se espera un entero > 0, en milisegundos)", f.key, raw))
			continue
		}
		*f.dst = time.Duration(ms) * time.Millisecond
	}
	if s.ElectionMin <= s.Heartbeat || s.ElectionMax <= s.ElectionMin {
		errs = append(errs, errors.New("se exige HEARTBEAT < ELECTION_MIN < ELECTION_MAX"))
	}
	if s.RPCTimeout >= s.ElectionMin {
		errs = append(errs, errors.New("RPC_TIMEOUT debe ser menor que ELECTION_MIN: una respuesta que llega después no sirve"))
	}
	if len(errs) > 0 {
		return Settings{}, errors.Join(errs...)
	}
	return s, nil
}

// Apply copia los temporizadores a la configuración de Raft.
func (s Settings) Apply(c *raft.Config) {
	c.HeartbeatInterval, c.ElectionMin, c.ElectionMax = s.Heartbeat, s.ElectionMin, s.ElectionMax
	c.ProposeTimeout, c.ReadTimeout = s.ProposeTimeout, s.ReadTimeout
}
