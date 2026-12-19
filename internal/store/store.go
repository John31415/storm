// Package store es el núcleo de disco del proceso `store` (docs/STORE.md §7): blobs
// inmutables con checksum SHA-256. Sin red y sin tiempo propio: el reloj es inyectado.
//
// STUB del commit de tests (rojo): solo ValidKey es real. La lógica llega en el commit siguiente.
package store

import (
	"errors"
	"io"
	"regexp"
	"strings"

	"github.com/John31415/storm/internal/clock"
)

var (
	ErrInvalidKey       = errors.New("clave de blob inválida")
	ErrNotFound         = errors.New("blob no encontrado")
	ErrConflict         = errors.New("la clave existe con otro contenido")
	ErrChecksumMismatch = errors.New("el contenido no coincide con el checksum declarado")
	ErrCorrupt          = errors.New("el blob en disco no coincide con su checksum")
	// ErrSimulatedCrash lo devuelve un Hook para simular la muerte del proceso: Put sale
	// de inmediato SIN limpiar nada, como haría un kill -9.
	ErrSimulatedCrash = errors.New("caída simulada")

	errNotImplemented = errors.New("no implementado")
)

// Puntos de inyección de Put, en orden.
const (
	PointCopying    = "copying"     // tras cada trozo copiado al temporal
	PointBodyCopied = "body_copied" // cuerpo completo escrito, antes de fsync
	PointSynced     = "synced"      // tras fsync del temporal, antes de link
	PointLinked     = "linked"      // tras link, antes de borrar el temporal
	PointTmpRemoved = "tmp_removed" // tras borrar el temporal, antes del fsync del directorio
)

// Hooks permite a los tests inyectar caídas. Nil en producción.
type Hooks interface{ At(point string) error }

type Options struct {
	Root  string // los blobs viven en Root/blobs/<key>
	Clock clock.Clock
	Hooks Hooks
}

type Info struct {
	Key      string `json:"key"`
	Size     int64  `json:"size"`
	Checksum string `json:"checksum"`
}

type Entry struct {
	Info
	AgeMS int64 `json:"age_ms"`
}

type Store struct{ o Options }

var keyRe = regexp.MustCompile(`^[a-z0-9._-]+(/[a-z0-9._-]+)*$`)

// ValidKey aplica PROTOCOLO §6: segmentos [a-z0-9._-] separados por «/», sin «.» ni «..»,
// y ningún segmento empieza por «.tmp-» o «.corrupt-» (nombres reservados del núcleo).
func ValidKey(key string) bool {
	if !keyRe.MatchString(key) {
		return false
	}
	for _, seg := range strings.Split(key, "/") {
		if seg == "." || seg == ".." || strings.HasPrefix(seg, ".tmp-") || strings.HasPrefix(seg, ".corrupt-") {
			return false
		}
	}
	return true
}

func Open(o Options) (*Store, error)                          { return nil, errNotImplemented }
func (s *Store) Put(key, checksum string, r io.Reader) (bool, error) { return false, errNotImplemented }
func (s *Store) Stat(key string) (Info, error)                { return Info{}, errNotImplemented }
func (s *Store) Get(key string) (io.ReadCloser, Info, error)  { return nil, Info{}, errNotImplemented }
func (s *Store) Delete(key, checksum string) error            { return errNotImplemented }
func (s *Store) Inventory(prefix string) ([]Entry, error)     { return nil, errNotImplemented }
