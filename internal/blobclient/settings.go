package blobclient

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Settings: parámetros del cliente de réplicas (docs/STORE.md §12), todos por entorno.
type Settings struct {
	RF       int
	Transfer time.Duration
	Deadline time.Duration
	Retry    time.Duration
}

func DefaultSettings() Settings {
	return Settings{RF: 3, Transfer: 60 * time.Second, Deadline: 30 * time.Second, Retry: 500 * time.Millisecond}
}

// LoadSettings lee STORM_STORE_RF, STORM_STORE_TRANSFER_TIMEOUT_MS (la misma variable que el
// proceso store), STORM_STORE_UPLOAD_DEADLINE_MS y STORM_STORE_RETRY_MS. Todos los errores a la vez.
func LoadSettings(getenv func(string) string) (Settings, error) {
	s := DefaultSettings()
	var errs []error
	pos := func(key string) (int, bool) {
		raw := strings.TrimSpace(getenv(key))
		if raw == "" {
			return 0, false
		}
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			errs = append(errs, fmt.Errorf("%s inválido: %q (se espera un entero > 0)", key, raw))
			return 0, false
		}
		return n, true
	}
	if n, ok := pos("STORM_STORE_RF"); ok {
		s.RF = n
	}
	if n, ok := pos("STORM_STORE_TRANSFER_TIMEOUT_MS"); ok {
		s.Transfer = time.Duration(n) * time.Millisecond
	}
	if n, ok := pos("STORM_STORE_UPLOAD_DEADLINE_MS"); ok {
		s.Deadline = time.Duration(n) * time.Millisecond
	}
	if n, ok := pos("STORM_STORE_RETRY_MS"); ok {
		s.Retry = time.Duration(n) * time.Millisecond
	}
	return s, errors.Join(errs...)
}
