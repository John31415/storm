package raft

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// WAL propio (docs/RAFT.md §5, con la enmienda de dos CRC). Un solo fichero que
// solo se añade al final. Registro:
//
//	+---------+----------+----------+------+-----------+
//	| len u32 | hcrc u32 | pcrc u32 | type | payload   |   little endian
//	+---------+----------+----------+------+-----------+
//	len  = 1 + len(payload)            (type + payload; len >= 1)
//	hcrc = CRC-32C(len en 4 bytes)     protege el campo len
//	pcrc = CRC-32C(type || payload)
//
// hcrc existe para poder distinguir una cola a medio escribir (el último
// registro, sin confirmar nadie) de un campo len dañado en medio del fichero.
const (
	walFileName  = "meta.wal"
	walMagic     = "STORMWAL"
	walVersion   = 1
	recHeader    = 1
	recHardState = 2
	recEntry     = 3
	recTruncate  = 4
	recHdrLen    = 12
	maxRecordLen = 8 << 20
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

var (
	// ErrWALCorrupt: el WAL está dañado en un punto donde descartar datos podría
	// perder entradas ya confirmadas. El proceso NO debe arrancar.
	ErrWALCorrupt = errors.New("raft: wal_corrupt")
	// ErrPeerSetMismatch: el WAL pertenece a otro nodo u otro conjunto de pares.
	ErrPeerSetMismatch = errors.New("raft: wal_peer_set_mismatch")
)

func corrupt(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrWALCorrupt, fmt.Sprintf(format, a...))
}

func encodeRecord(typ byte, payload []byte) []byte {
	buf := make([]byte, recHdrLen+1+len(payload))
	binary.LittleEndian.PutUint32(buf[0:], uint32(1+len(payload)))
	binary.LittleEndian.PutUint32(buf[4:], crc32.Checksum(buf[0:4], crcTable))
	buf[recHdrLen] = typ
	copy(buf[recHdrLen+1:], payload)
	binary.LittleEndian.PutUint32(buf[8:], crc32.Checksum(buf[recHdrLen:], crcTable))
	return buf
}

func putStr(b []byte, s string) []byte {
	b = binary.LittleEndian.AppendUint16(b, uint16(len(s)))
	return append(b, s...)
}

func getStr(b []byte) (string, []byte, bool) {
	if len(b) < 2 {
		return "", nil, false
	}
	n := int(binary.LittleEndian.Uint16(b))
	if len(b) < 2+n {
		return "", nil, false
	}
	return string(b[2 : 2+n]), b[2+n:], true
}

func headerPayload(nodeID string, peers []string) []byte {
	b := append([]byte(walMagic), 0, 0, 0, 0)
	binary.LittleEndian.PutUint32(b[len(walMagic):], walVersion)
	b = putStr(b, nodeID)
	b = binary.LittleEndian.AppendUint16(b, uint16(len(peers)))
	for _, p := range peers {
		b = putStr(b, p)
	}
	return b
}

func hardStatePayload(hs HardState) []byte {
	b := binary.LittleEndian.AppendUint64(nil, hs.Term)
	return putStr(b, hs.VotedFor)
}

func entryPayload(e Entry) []byte {
	b := binary.LittleEndian.AppendUint64(nil, e.Index)
	b = binary.LittleEndian.AppendUint64(b, e.Term)
	b = append(b, byte(e.Kind))
	return append(b, e.Data...)
}

func allZero(b []byte) bool {
	for _, x := range b {
		if x != 0 {
			return false
		}
	}
	return true
}

type replayResult struct {
	hs        HardState
	entries   []Entry
	validEnd  int  // fin del último registro válido
	tail      int  // bytes de cola dañada que hay que descartar
	sawHeader bool // el fichero tenía una cabecera válida
}

// replay reconstruye el estado a partir de los bytes del fichero. Es una función
// pura para poder probarla de forma exhaustiva. Reglas (RAFT.md §5):
//  1. registro completo y válido => se aplica;
//  2. cola rota (cortada, rellena de ceros, o último registro con pcrc malo) => se
//     descarta SOLO si es el final del fichero;
//  3. cualquier otro daño => ErrWALCorrupt.
func replay(data []byte, nodeID string, peers []string) (replayResult, error) {
	var r replayResult
	pos := 0
	finish := func() (replayResult, error) { r.validEnd, r.tail = pos, len(data)-pos; return r, nil }
	for pos < len(data) {
		rest := data[pos:]
		if len(rest) < recHdrLen {
			return finish() // cabecera cortada
		}
		ln := binary.LittleEndian.Uint32(rest[0:])
		hcrc := binary.LittleEndian.Uint32(rest[4:])
		pcrc := binary.LittleEndian.Uint32(rest[8:])
		if crc32.Checksum(rest[0:4], crcTable) != hcrc {
			if allZero(rest) {
				return finish() // relleno de ceros al extender el fichero
			}
			return r, corrupt("cabecera de registro inválida en el desplazamiento %d", pos)
		}
		if ln < 1 || ln > maxRecordLen {
			return r, corrupt("longitud %d implausible en el desplazamiento %d", ln, pos)
		}
		end := recHdrLen + int(ln)
		if end > len(rest) {
			return finish() // payload cortado
		}
		body := rest[recHdrLen:end]
		if crc32.Checksum(body, crcTable) != pcrc {
			if end == len(rest) {
				return finish() // último registro con contenido dañado
			}
			return r, corrupt("CRC de payload inválido en el desplazamiento %d con %d bytes después", pos, len(rest)-end)
		}
		if err := r.apply(body[0], body[1:], pos, nodeID, peers); err != nil {
			return r, err
		}
		pos += end
	}
	r.validEnd = pos
	return r, nil
}

func (r *replayResult) apply(typ byte, p []byte, pos int, nodeID string, peers []string) error {
	if typ != recHeader && !r.sawHeader {
		return corrupt("registro de tipo %d antes de la cabecera (desplazamiento %d)", typ, pos)
	}
	switch typ {
	case recHeader:
		if r.sawHeader {
			return corrupt("cabecera repetida en el desplazamiento %d", pos)
		}
		if len(p) < len(walMagic)+4 || string(p[:len(walMagic)]) != walMagic {
			return corrupt("magia inválida")
		}
		if v := binary.LittleEndian.Uint32(p[len(walMagic):]); v != walVersion {
			return corrupt("versión %d no soportada", v)
		}
		rest := p[len(walMagic)+4:]
		id, rest, ok := getStr(rest)
		if !ok || len(rest) < 2 {
			return corrupt("cabecera truncada")
		}
		n := int(binary.LittleEndian.Uint16(rest))
		rest = rest[2:]
		got := make([]string, 0, n)
		for i := 0; i < n; i++ {
			var s string
			if s, rest, ok = getStr(rest); !ok {
				return corrupt("cabecera truncada en los pares")
			}
			got = append(got, s)
		}
		if id != nodeID || len(got) != len(peers) {
			return fmt.Errorf("%w: el WAL es de %q con pares %v; se pidió %q con %v", ErrPeerSetMismatch, id, got, nodeID, peers)
		}
		for i := range got {
			if got[i] != peers[i] {
				return fmt.Errorf("%w: el WAL es de %q con pares %v; se pidió %q con %v", ErrPeerSetMismatch, id, got, nodeID, peers)
			}
		}
		r.sawHeader = true
	case recHardState:
		if len(p) < 10 {
			return corrupt("estado duro truncado en %d", pos)
		}
		term := binary.LittleEndian.Uint64(p)
		voted, _, ok := getStr(p[8:])
		if !ok {
			return corrupt("estado duro truncado en %d", pos)
		}
		if term < r.hs.Term {
			return corrupt("el mandato baja de %d a %d en %d", r.hs.Term, term, pos)
		}
		r.hs = HardState{Term: term, VotedFor: voted}
	case recEntry:
		if len(p) < 17 {
			return corrupt("entrada truncada en %d", pos)
		}
		e := Entry{Index: binary.LittleEndian.Uint64(p), Term: binary.LittleEndian.Uint64(p[8:]), Kind: Kind(p[16])}
		if len(p) > 17 {
			e.Data = append([]byte(nil), p[17:]...)
		}
		if e.Index != uint64(len(r.entries))+1 {
			return corrupt("entrada %d tras %d en %d (hueco o repetición)", e.Index, len(r.entries), pos)
		}
		if n := len(r.entries); n > 0 && e.Term < r.entries[n-1].Term {
			return corrupt("el mandato del log baja en la entrada %d", e.Index)
		}
		r.entries = append(r.entries, e)
	case recTruncate:
		if len(p) != 8 {
			return corrupt("truncado mal formado en %d", pos)
		}
		from := binary.LittleEndian.Uint64(p)
		if from < 1 || from > uint64(len(r.entries))+1 {
			return corrupt("truncado en %d fuera de rango (log=%d) en %d", from, len(r.entries), pos)
		}
		r.entries = r.entries[:from-1]
	default:
		return corrupt("tipo de registro %d desconocido en %d", typ, pos)
	}
	return nil
}

// FileStorage implementa Storage sobre el WAL. Save es durable al volver (fsync).
type FileStorage struct {
	mu     sync.Mutex
	f      *os.File
	dir    string
	hs     HardState
	es     []Entry
	tail   int
	syncs  int
	broken error
	closed bool
}

// OpenFileStorage abre (o crea) el WAL de dir. Se niega a arrancar con ErrWALCorrupt
// ante un daño en medio del fichero, y con ErrPeerSetMismatch si el WAL es de otro
// nodo u otro conjunto de pares. Una cola dañada (lo que deja un fallo durante un
// Save sin confirmar) se descarta y se informa con wal_tail_truncated.
func OpenFileStorage(dir, nodeID string, peers []string, log *slog.Logger) (*FileStorage, error) {
	if log == nil {
		log = slog.New(slog.NewTextHandler(discardWriter{}, nil))
	}
	sorted := append([]string(nil), peers...)
	sort.Strings(sorted)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, walFileName)
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	s := &FileStorage{dir: dir}
	var r replayResult
	if err == nil {
		if r, err = replay(data, nodeID, sorted); err != nil {
			return nil, err
		}
	}
	if !r.sawHeader {
		// Fichero nuevo, o creado pero sin cabecera durable: no se confirmó nada
		// todavía (la cabecera precede a cualquier Save), así que se reinicia.
		if err := s.create(path, nodeID, sorted); err != nil {
			return nil, err
		}
		return s, nil
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	s.f, s.hs, s.es, s.tail = f, r.hs, r.entries, r.tail
	if r.tail > 0 {
		if err := f.Truncate(int64(r.validEnd)); err != nil {
			f.Close()
			return nil, err
		}
		if err := f.Sync(); err != nil {
			f.Close()
			return nil, err
		}
		log.Warn("wal_tail_truncated", "bytes", r.tail, "valid_end", r.validEnd, "entries", len(r.entries))
	}
	return s, nil
}

func (s *FileStorage) create(path, nodeID string, peers []string) error {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(encodeRecord(recHeader, headerPayload(nodeID, peers))); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := syncDir(s.dir); err != nil { // el directorio también: si no, el fichero puede no existir tras caer
		f.Close()
		return err
	}
	s.f = f
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }

// Load devuelve el estado recuperado al abrir (y el mantenido desde entonces).
func (s *FileStorage) Load() (HardState, []Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hs, append([]Entry(nil), s.es...), nil
}

// Snapshot devuelve una copia de lo durable (tests y comprobadores).
func (s *FileStorage) Snapshot() (HardState, []Entry) {
	hs, es, _ := s.Load()
	return hs, es
}

// TailDiscarded es el número de bytes de cola dañada que se descartaron al abrir.
func (s *FileStorage) TailDiscarded() int { return s.tail }

// Syncs cuenta los fsync de Save que tuvieron éxito.
func (s *FileStorage) Syncs() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.syncs
}

// Save añade al final, en este orden, truncado, entradas y estado duro, con UN
// write y UN fsync. Los argumentos inválidos se rechazan sin tocar el fichero.
// Un fallo de E/S deja el almacenamiento inutilizable (el nodo debe detenerse).
func (s *FileStorage) Save(hs *HardState, truncateFrom uint64, es []Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("raft: almacenamiento cerrado")
	}
	if s.broken != nil {
		return fmt.Errorf("raft: almacenamiento roto por un error previo: %w", s.broken)
	}
	n := uint64(len(s.es))
	keep := n
	if truncateFrom > 0 {
		if truncateFrom > n+1 {
			return fmt.Errorf("raft: truncado en %d fuera de rango (log=%d)", truncateFrom, n)
		}
		keep = truncateFrom - 1
	}
	for i, e := range es {
		if e.Index != keep+1+uint64(i) {
			return fmt.Errorf("raft: hueco: entrada %d tras %d", e.Index, keep+uint64(i))
		}
		if len(e.Data)+17+1 > maxRecordLen {
			return fmt.Errorf("raft: entrada %d demasiado grande (%d bytes)", e.Index, len(e.Data))
		}
	}
	if hs != nil && hs.Term < s.hs.Term {
		return fmt.Errorf("raft: el mandato no puede bajar (%d -> %d)", s.hs.Term, hs.Term)
	}
	if truncateFrom == 0 && len(es) == 0 && hs == nil {
		return nil
	}
	var buf bytes.Buffer
	if truncateFrom > 0 && truncateFrom <= n { // truncar más allá del final no cambia nada
		buf.Write(encodeRecord(recTruncate, binary.LittleEndian.AppendUint64(nil, truncateFrom)))
	}
	for _, e := range es {
		buf.Write(encodeRecord(recEntry, entryPayload(e)))
	}
	if hs != nil {
		buf.Write(encodeRecord(recHardState, hardStatePayload(*hs)))
	}
	if _, err := s.f.Write(buf.Bytes()); err != nil {
		s.broken = err
		return err
	}
	if err := s.f.Sync(); err != nil {
		s.broken = err
		return err
	}
	s.syncs++
	s.es = append(s.es[:keep:keep], es...)
	if hs != nil {
		s.hs = *hs
	}
	return nil
}

func (s *FileStorage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.f.Close()
}
