package store

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Settings son los parámetros del proceso store (docs/STORE.md §12). Todos por entorno.
type Settings struct {
	Transfer time.Duration // plazo de una transferencia completa (PUT, GET de pull)
	MaxBlob  int64         // tope de tamaño de un blob en bytes
}

func DefaultSettings() Settings {
	return Settings{Transfer: 60 * time.Second, MaxBlob: 512 << 20}
}

// LoadSettings lee STORM_STORE_TRANSFER_TIMEOUT_MS y STORM_STORE_MAX_BLOB_MB. Devuelve todos los
// errores a la vez. El mayor dataset actual pesa 123 MB (digit-recognizer).
func LoadSettings(getenv func(string) string) (Settings, error) {
	s := DefaultSettings()
	var errs []error
	pos := func(key string) (int64, bool) {
		raw := strings.TrimSpace(getenv(key))
		if raw == "" {
			return 0, false
		}
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n <= 0 {
			errs = append(errs, fmt.Errorf("%s inválido: %q (se espera un entero > 0)", key, raw))
			return 0, false
		}
		return n, true
	}
	if n, ok := pos("STORM_STORE_TRANSFER_TIMEOUT_MS"); ok {
		s.Transfer = time.Duration(n) * time.Millisecond
	}
	if n, ok := pos("STORM_STORE_MAX_BLOB_MB"); ok {
		s.MaxBlob = n << 20
	}
	return s, errors.Join(errs...)
}
