// Package store es el núcleo de disco del proceso `store` (docs/STORE.md §7): blobs
// inmutables con checksum SHA-256. Sin red y sin tiempo propio: el reloj es inyectado.
//
// Formato en disco (Root/blobs/<key>): cabecera fija de 83 bytes («STORMBLOB1\n» + checksum
// «sha256:<64 hex>» + «\n») seguida del cuerpo. Así el checksum viaja en el MISMO fichero que se
// publica con link(2) y sobrevive a un reinicio: sin ficheros auxiliares que puedan quedar
// desincronizados.
package store

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"syscall"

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

const (
	magic     = "STORMBLOB1\n"
	sumLen    = len("sha256:") + 64
	headerLen = len(magic) + sumLen + 1
	chunk     = 32 << 10
)

var sumRe = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

type Store struct{ o Options }

// Open prepara la raíz y borra todo temporal (.tmp-*) que dejó un proceso anterior: al arrancar
// no hay escritores, así que cualquier temporal es resto de una caída.
func Open(o Options) (*Store, error) {
	if o.Root == "" || o.Clock == nil {
		return nil, errors.New("store: Root y Clock son obligatorios")
	}
	if err := os.MkdirAll(filepath.Join(o.Root, "blobs"), 0o755); err != nil {
		return nil, err
	}
	s := &Store{o: o}
	err := filepath.WalkDir(filepath.Join(o.Root, "blobs"), func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasPrefix(d.Name(), ".tmp-") {
			return os.Remove(p)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("store: limpiar temporales: %w", err)
	}
	return s, nil
}

func (s *Store) path(key string) string {
	return filepath.Join(s.o.Root, "blobs", filepath.FromSlash(key))
}

func (s *Store) hook(p string) error {
	if s.o.Hooks == nil {
		return nil
	}
	return s.o.Hooks.At(p)
}

func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		d.Close()
	}
}

// readHeader lee y valida la cabecera; deja el cursor al inicio del cuerpo.
func readHeader(f *os.File) (string, error) {
	buf := make([]byte, headerLen)
	if _, err := io.ReadFull(f, buf); err != nil {
		return "", ErrCorrupt
	}
	sum := string(buf[len(magic) : headerLen-1])
	if string(buf[:len(magic)]) != magic || buf[headerLen-1] != '\n' || !sumRe.MatchString(sum) {
		return "", ErrCorrupt
	}
	return sum, nil
}

// stat devuelve la información de la cabecera (no recalcula el cuerpo: eso lo hace Get).
func (s *Store) stat(key string) (Info, error) {
	f, err := os.Open(s.path(key))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
			return Info{}, ErrNotFound
		}
		return Info{}, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return Info{}, err
	}
	if st.IsDir() {
		return Info{}, ErrNotFound
	}
	sum, err := readHeader(f)
	if err != nil {
		return Info{}, err
	}
	return Info{Key: key, Size: st.Size() - int64(headerLen), Checksum: sum}, nil
}

func (s *Store) Stat(key string) (Info, error) {
	if !ValidKey(key) {
		return Info{}, ErrInvalidKey
	}
	return s.stat(key)
}

// Put guarda el blob si no existe. created=false significa «ya existía con el mismo contenido».
// Una clave existente con otro contenido da ErrConflict y nunca se sobrescribe (link(2) falla con
// EEXIST de forma atómica: dos Put concurrentes con contenidos distintos no pueden pisarse).
func (s *Store) Put(key, checksum string, r io.Reader) (created bool, err error) {
	if !ValidKey(key) {
		return false, ErrInvalidKey
	}
	if !sumRe.MatchString(checksum) {
		return false, fmt.Errorf("%w: formato de checksum inválido", ErrChecksumMismatch)
	}
	dst := s.path(key)
	if info, err := s.stat(key); err == nil { // camino rápido: ya existe
		if info.Checksum == checksum {
			return false, nil
		}
		return false, ErrConflict
	} else if !errors.Is(err, ErrNotFound) {
		return false, err
	}
	dir := filepath.Dir(dst)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		if errors.Is(err, syscall.ENOTDIR) || errors.Is(err, fs.ErrExist) {
			return false, fmt.Errorf("%w: un prefijo de la clave es un blob", ErrConflict)
		}
		return false, err
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return false, err
	}
	tmpName := tmp.Name()
	cleanup := true // una caída simulada lo desactiva: un kill -9 no limpia
	defer func() {
		_ = tmp.Close()
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	at := func(p string) error {
		err := s.hook(p)
		if errors.Is(err, ErrSimulatedCrash) {
			cleanup = false
		}
		return err
	}

	if _, err := tmp.WriteString(magic + checksum + "\n"); err != nil {
		return false, err
	}
	h := sha256.New()
	buf := make([]byte, chunk)
	for {
		n, rerr := r.Read(buf)
		if n > 0 {
			h.Write(buf[:n])
			if _, err := tmp.Write(buf[:n]); err != nil {
				return false, err
			}
			if err := at(PointCopying); err != nil {
				return false, err
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return false, rerr
		}
	}
	if got := "sha256:" + hex.EncodeToString(h.Sum(nil)); got != checksum {
		return false, fmt.Errorf("%w: recibido %s", ErrChecksumMismatch, got)
	}
	if err := at(PointBodyCopied); err != nil {
		return false, err
	}
	if err := tmp.Sync(); err != nil {
		return false, err
	}
	if err := tmp.Close(); err != nil {
		return false, err
	}
	if err := at(PointSynced); err != nil {
		return false, err
	}
	if err := os.Link(tmpName, dst); err != nil {
		if errors.Is(err, fs.ErrExist) { // otro Put ganó la carrera
			info, serr := s.stat(key)
			if serr != nil {
				return false, serr
			}
			if info.Checksum == checksum {
				return false, nil
			}
			return false, ErrConflict
		}
		return false, err
	}
	if err := at(PointLinked); err != nil {
		return false, err
	}
	if err := os.Remove(tmpName); err != nil {
		return false, err
	}
	cleanup = false
	if err := at(PointTmpRemoved); err != nil {
		return false, err
	}
	syncDir(dir)
	return true, nil
}

type body struct {
	io.Reader
	io.Closer
}

// Get verifica TODO el cuerpo contra el checksum de la cabecera antes de servir. Si no coincide
// aparta el fichero a .corrupt-<n> (desaparece de Stat e Inventory) y devuelve ErrCorrupt.
func (s *Store) Get(key string) (io.ReadCloser, Info, error) {
	if !ValidKey(key) {
		return nil, Info{}, ErrInvalidKey
	}
	p := s.path(key)
	f, err := os.Open(p)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
			return nil, Info{}, ErrNotFound
		}
		return nil, Info{}, err
	}
	st, err := f.Stat()
	if err != nil || st.IsDir() {
		f.Close()
		return nil, Info{}, ErrNotFound
	}
	quarantine := func() error {
		f.Close()
		dst := filepath.Join(filepath.Dir(p), fmt.Sprintf(".corrupt-%d", s.o.Clock.Now().UnixNano()))
		_ = os.Rename(p, dst)
		return ErrCorrupt
	}
	want, err := readHeader(f)
	if err != nil {
		return nil, Info{}, quarantine()
	}
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		f.Close()
		return nil, Info{}, err
	}
	if "sha256:"+hex.EncodeToString(h.Sum(nil)) != want {
		return nil, Info{}, quarantine()
	}
	if _, err := f.Seek(int64(headerLen), io.SeekStart); err != nil {
		f.Close()
		return nil, Info{}, err
	}
	return body{Reader: f, Closer: f}, Info{Key: key, Size: n, Checksum: want}, nil
}

// Delete borra solo si el checksum coincide (no borra un blob distinto que haya aparecido).
func (s *Store) Delete(key, checksum string) error {
	if !ValidKey(key) {
		return ErrInvalidKey
	}
	info, err := s.stat(key)
	if err != nil {
		return err
	}
	if info.Checksum != checksum {
		return ErrConflict
	}
	if err := os.Remove(s.path(key)); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return ErrNotFound
		}
		return err
	}
	syncDir(filepath.Dir(s.path(key)))
	return nil
}

// Inventory lista los blobs con cabecera válida cuya clave empieza por prefix, ordenados por
// clave. age_ms = reloj inyectado − mtime: lo calcula el propio store (no se comparan relojes
// entre nodos). Ignora temporales y ficheros en cuarentena. El checksum sale de la cabecera: no
// detecta corrupción del cuerpo (límite declarado en STORE.md §7).
func (s *Store) Inventory(prefix string) ([]Entry, error) {
	root := filepath.Join(s.o.Root, "blobs")
	var out []Entry
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || strings.HasPrefix(d.Name(), ".tmp-") || strings.HasPrefix(d.Name(), ".corrupt-") {
			return nil
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		key := filepath.ToSlash(rel)
		if !strings.HasPrefix(key, prefix) || !ValidKey(key) {
			return nil
		}
		info, err := s.stat(key)
		if err != nil {
			return nil // sin cabecera válida: no se anuncia
		}
		fi, err := d.Info()
		if err != nil {
			return nil
		}
		age := s.o.Clock.Now().Sub(fi.ModTime()).Milliseconds()
		if age < 0 {
			age = 0
		}
		out = append(out, Entry{Info: info, AgeMS: age})
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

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
