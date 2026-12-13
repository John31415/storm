package raft

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"
)

var walPeers = []string{"n1", "n2", "n3", "n4", "n5"}

func walEntry(i, term uint64, s string) Entry {
	return Entry{Index: i, Term: term, Kind: KindCommand, Data: []byte(s)}
}

func openWAL(t *testing.T, dir string) *FileStorage {
	t.Helper()
	s, err := OpenFileStorage(dir, "n1", walPeers, nil)
	if err != nil {
		t.Fatalf("OpenFileStorage: %v", err)
	}
	return s
}

func mustSave(t *testing.T, s Storage, hs *HardState, trunc uint64, es ...Entry) {
	t.Helper()
	if err := s.Save(hs, trunc, es); err != nil {
		t.Fatalf("Save: %v", err)
	}
}

func state(t *testing.T, s Storage) (HardState, []Entry) {
	t.Helper()
	hs, es, err := s.Load()
	if err != nil {
		t.Fatal(err)
	}
	return hs, es
}

func sameEntries(a, b []Entry) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Index != b[i].Index || a[i].Term != b[i].Term || a[i].Kind != b[i].Kind || !bytes.Equal(a[i].Data, b[i].Data) {
			return false
		}
	}
	return true
}

func TestWALRoundTripAndTruncate(t *testing.T) {
	dir := t.TempDir()
	s := openWAL(t, dir)
	if hs, es := state(t, s); hs != (HardState{}) || len(es) != 0 {
		t.Fatalf("un WAL nuevo debe estar vacío: %+v %v", hs, es)
	}
	mustSave(t, s, &HardState{1, ""}, 0, walEntry(1, 1, "a"), walEntry(2, 1, "b"), walEntry(3, 1, "c"))
	mustSave(t, s, &HardState{2, "n2"}, 0, walEntry(4, 2, "d"))
	mustSave(t, s, nil, 3, walEntry(3, 3, "C"), walEntry(4, 3, "D"), walEntry(5, 3, "E")) // conflicto real
	mustSave(t, s, &HardState{3, "n1"}, 0)
	want := []Entry{walEntry(1, 1, "a"), walEntry(2, 1, "b"), walEntry(3, 3, "C"), walEntry(4, 3, "D"), walEntry(5, 3, "E")}
	if _, es := state(t, s); !sameEntries(es, want) {
		t.Fatalf("estado en memoria: %+v", es)
	}
	s.Close()
	s2 := openWAL(t, dir)
	hs, es := state(t, s2)
	if hs != (HardState{3, "n1"}) || !sameEntries(es, want) {
		t.Fatalf("tras reabrir: hs=%+v es=%+v", hs, es)
	}
	if s2.TailDiscarded() != 0 {
		t.Fatalf("un cierre limpio no debe descartar cola: %d", s2.TailDiscarded())
	}
	// Binario arbitrario y comando grande.
	big := bytes.Repeat([]byte{0, 1, 2, 255}, 16<<10)
	mustSave(t, s2, nil, 0, Entry{Index: 6, Term: 3, Kind: KindCommand, Data: big}, Entry{Index: 7, Term: 3, Kind: KindNoop})
	s2.Close()
	_, es = state(t, openWAL(t, dir))
	if len(es) != 7 || !bytes.Equal(es[5].Data, big) || es[6].Kind != KindNoop {
		t.Fatal("el comando binario grande o el no-op no sobrevivieron")
	}
}

func TestWALSaveRejectsBadArgumentsWithoutTouchingTheFile(t *testing.T) {
	dir := t.TempDir()
	s := openWAL(t, dir)
	mustSave(t, s, &HardState{2, "n3"}, 0, walEntry(1, 2, "a"), walEntry(2, 2, "b"))
	path := filepath.Join(dir, walFileName)
	before, _ := os.ReadFile(path)
	bad := []struct {
		name string
		hs   *HardState
		tr   uint64
		es   []Entry
	}{
		{"hueco", nil, 0, []Entry{walEntry(4, 2, "x")}},
		{"repetición", nil, 0, []Entry{walEntry(2, 2, "x")}},
		{"truncado fuera de rango", nil, 9, nil},
		{"mandato que baja", &HardState{1, ""}, 0, nil},
		{"índice tras truncado", nil, 2, []Entry{walEntry(3, 3, "x")}},
	}
	for _, c := range bad {
		if err := s.Save(c.hs, c.tr, c.es); err == nil {
			t.Errorf("%s: Save debía fallar", c.name)
		}
	}
	if after, _ := os.ReadFile(path); !bytes.Equal(before, after) {
		t.Fatal("un Save rechazado modificó el fichero")
	}
	n := s.Syncs()
	mustSave(t, s, nil, 0) // sin cambios: no cuesta un fsync
	if s.Syncs() != n {
		t.Fatal("un Save vacío hizo fsync")
	}
	mustSave(t, s, nil, 0, walEntry(3, 2, "ok")) // sigue usable
}

// record describe un registro tal como lo escribe Save, y el estado tras aplicarlo.
type walRec struct {
	end int
	hs  HardState
	n   int
}

// buildFile devuelve el contenido de un WAL con dos lotes, y el estado esperado
// tras cada registro (sin truncados, para que el modelo sea trivial).
func buildFile(t *testing.T) ([]byte, []walRec, []Entry) {
	t.Helper()
	all := []Entry{walEntry(1, 1, "uno"), walEntry(2, 1, "dos"), walEntry(3, 1, "tres"), walEntry(4, 2, "cuatro")}
	var buf bytes.Buffer
	var recs []walRec
	add := func(rec []byte, hs HardState, n int) {
		buf.Write(rec)
		recs = append(recs, walRec{buf.Len(), hs, n})
	}
	hs := HardState{}
	add(encodeRecord(recHeader, headerPayload("n1", walPeers)), hs, 0)
	for i := 0; i < 3; i++ { // lote 1: 3 entradas y el estado duro
		add(encodeRecord(recEntry, entryPayload(all[i])), hs, i+1)
	}
	hs = HardState{1, ""}
	add(encodeRecord(recHardState, hardStatePayload(hs)), hs, 3)
	add(encodeRecord(recEntry, entryPayload(all[3])), hs, 4) // lote 2
	hs = HardState{2, "n2"}
	add(encodeRecord(recHardState, hardStatePayload(hs)), hs, 4)
	return buf.Bytes(), recs, all
}

func writeWAL(t *testing.T, data []byte) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, walFileName), data, 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

// Cortar el fichero en CADA desplazamiento posible (lo que deja una caída durante
// un Save): siempre abre, el estado es el del último registro completo, la cola se
// descarta y el almacenamiento sigue siendo usable.
func TestWALTornTailEveryCut(t *testing.T) {
	data, recs, all := buildFile(t)
	for cut := 0; cut <= len(data); cut++ {
		dir := writeWAL(t, data[:cut])
		s, err := OpenFileStorage(dir, "n1", walPeers, nil)
		if err != nil {
			t.Fatalf("corte en %d/%d: %v", cut, len(data), err)
		}
		exp := walRec{end: 0}
		for _, r := range recs {
			if r.end <= cut {
				exp = r
			}
		}
		hs, es := state(t, s)
		if hs != exp.hs || !sameEntries(es, all[:exp.n]) {
			t.Fatalf("corte en %d: hs=%+v n=%d, esperaba hs=%+v n=%d", cut, hs, len(es), exp.hs, exp.n)
		}
		wantSize := exp.end
		if exp.end == 0 { // sin cabecera durable: se reinicia con una cabecera nueva
			wantSize = recs[0].end
		} else if s.TailDiscarded() != cut-exp.end {
			t.Fatalf("corte en %d: cola descartada %d, esperaba %d", cut, s.TailDiscarded(), cut-exp.end)
		}
		if st, _ := os.Stat(filepath.Join(dir, walFileName)); int(st.Size()) != wantSize {
			t.Fatalf("corte en %d: el fichero mide %d, esperaba %d", cut, st.Size(), wantSize)
		}
		next := Entry{Index: uint64(exp.n) + 1, Term: 9, Kind: KindCommand, Data: []byte("nuevo")}
		if err := s.Save(&HardState{9, "n3"}, 0, []Entry{next}); err != nil {
			t.Fatalf("corte en %d: no se puede seguir escribiendo: %v", cut, err)
		}
		s.Close()
		s2 := openWAL(t, dir)
		hs, es = state(t, s2)
		if hs != (HardState{9, "n3"}) || len(es) != exp.n+1 || string(es[exp.n].Data) != "nuevo" {
			t.Fatalf("corte en %d: tras escribir y reabrir: hs=%+v n=%d", cut, hs, len(es))
		}
		s2.Close()
	}
}

// Un bit volteado en CUALQUIER byte anterior al último registro no se puede
// confundir con una cola rota: el proceso no arranca.
func TestWALBitFlipBeforeLastRecordRefusesToStart(t *testing.T) {
	data, recs, _ := buildFile(t)
	lastStart := recs[len(recs)-2].end
	for off := 0; off < lastStart; off++ {
		for _, bit := range []byte{0x01, 0x80} {
			mut := append([]byte(nil), data...)
			mut[off] ^= bit
			_, err := OpenFileStorage(writeWAL(t, mut), "n1", walPeers, nil)
			if !errors.Is(err, ErrWALCorrupt) && !errors.Is(err, ErrPeerSetMismatch) {
				t.Fatalf("bit %#x volteado en %d (de %d): err=%v, esperaba wal_corrupt", bit, off, len(data), err)
			}
		}
	}
}

// En el ÚLTIMO registro: contenido dañado con longitud íntegra y fin en el EOF => cola
// rota (se descarta). Un campo len dañado => se rechaza (decisión conservadora).
func TestWALLastRecordDamage(t *testing.T) {
	data, recs, all := buildFile(t)
	lastStart := recs[len(recs)-2].end
	// pcrc (bytes 8..11 del registro) y payload: contenido dañado => cola rota.
	for off := lastStart + 8; off < len(data); off++ {
		mut := append([]byte(nil), data...)
		mut[off] ^= 0x10
		s, err := OpenFileStorage(writeWAL(t, mut), "n1", walPeers, nil)
		if err != nil {
			t.Fatalf("pcrc/payload dañado en %d: %v", off, err)
		}
		hs, es := state(t, s)
		if hs != recs[len(recs)-2].hs || !sameEntries(es, all) || s.TailDiscarded() != len(data)-lastStart {
			t.Fatalf("pcrc/payload dañado en %d: hs=%+v n=%d tail=%d", off, hs, len(es), s.TailDiscarded())
		}
	}
	// len y hcrc (bytes 0..7): la longitud no es fiable => no se puede saber dónde
	// acaba el registro, y se rechaza en vez de adivinar.
	for off := lastStart; off < lastStart+8; off++ {
		mut := append([]byte(nil), data...)
		mut[off] ^= 0x10
		if _, err := OpenFileStorage(writeWAL(t, mut), "n1", walPeers, nil); !errors.Is(err, ErrWALCorrupt) {
			t.Fatalf("len/hcrc del último registro dañado en %d: err=%v", off, err)
		}
	}
}

func TestWALZeroAndGarbageTail(t *testing.T) {
	data, _, all := buildFile(t)
	// Relleno de ceros (lo que deja una extensión del fichero sin datos): cola rota.
	s, err := OpenFileStorage(writeWAL(t, append(append([]byte(nil), data...), make([]byte, 4096)...)), "n1", walPeers, nil)
	if err != nil {
		t.Fatal(err)
	}
	if hs, es := state(t, s); hs != (HardState{2, "n2"}) || !sameEntries(es, all) || s.TailDiscarded() != 4096 {
		t.Fatalf("cola de ceros: hs=%+v n=%d tail=%d", hs, len(es), s.TailDiscarded())
	}
	// Menos bytes que una cabecera de registro: cabecera cortada.
	s, err = OpenFileStorage(writeWAL(t, append(append([]byte(nil), data...), 7, 7, 7, 7, 7)), "n1", walPeers, nil)
	if err != nil || s.TailDiscarded() != 5 {
		t.Fatalf("5 bytes sueltos: err=%v tail=%d", err, s.TailDiscarded())
	}
	// Basura no nula con forma de cabecera: NO se descarta (podría ser un registro dañado).
	garbage := bytes.Repeat([]byte{0xAB}, 20)
	if _, err = OpenFileStorage(writeWAL(t, append(append([]byte(nil), data...), garbage...)), "n1", walPeers, nil); !errors.Is(err, ErrWALCorrupt) {
		t.Fatalf("basura no nula: err=%v, esperaba wal_corrupt", err)
	}
}

func TestWALRefusesDifferentPeerSetOrNode(t *testing.T) {
	dir := t.TempDir()
	openWAL(t, dir).Close()
	cases := []struct {
		id    string
		peers []string
	}{
		{"n2", walPeers},
		{"n1", []string{"n1", "n2", "n3"}},
		{"n1", []string{"n1", "n2", "n3", "n4", "n6"}},
		{"n1", append(append([]string(nil), walPeers...), "n6")},
	}
	for _, c := range cases {
		if _, err := OpenFileStorage(dir, c.id, c.peers, nil); !errors.Is(err, ErrPeerSetMismatch) {
			t.Errorf("%s %v: err=%v, esperaba wal_peer_set_mismatch", c.id, c.peers, err)
		}
	}
	// El orden en que se pasan los pares no importa.
	rev := append([]string(nil), walPeers...)
	sort.Sort(sort.Reverse(sort.StringSlice(rev)))
	if _, err := OpenFileStorage(dir, "n1", rev, nil); err != nil {
		t.Fatalf("mismo conjunto en otro orden: %v", err)
	}
}

func TestWALReplayRejectsStructuralDamage(t *testing.T) {
	hdr := encodeRecord(recHeader, headerPayload("n1", walPeers))
	e := func(i, term uint64) []byte { return encodeRecord(recEntry, entryPayload(walEntry(i, term, "x"))) }
	cases := map[string][]byte{
		"hueco de índices":    append(append(append([]byte(nil), hdr...), e(1, 1)...), e(3, 1)...),
		"el mandato baja":     append(append(append([]byte(nil), hdr...), e(1, 2)...), e(2, 1)...),
		"sin cabecera":        e(1, 1),
		"cabecera repetida":   append(append([]byte(nil), hdr...), hdr...),
		"tipo desconocido":    append(append([]byte(nil), hdr...), encodeRecord(99, []byte("x"))...),
		"truncado fuera":      append(append([]byte(nil), hdr...), encodeRecord(recTruncate, []byte{5, 0, 0, 0, 0, 0, 0, 0})...),
		"el estado duro baja": append(append(append([]byte(nil), hdr...), encodeRecord(recHardState, hardStatePayload(HardState{5, ""}))...), encodeRecord(recHardState, hardStatePayload(HardState{4, ""}))...),
	}
	for name, data := range cases {
		// Un registro válido al final impide que el daño se tome por una cola rota.
		data = append(data, encodeRecord(recHardState, hardStatePayload(HardState{9, ""}))...)
		if _, err := OpenFileStorage(writeWAL(t, data), "n1", walPeers, nil); !errors.Is(err, ErrWALCorrupt) {
			t.Errorf("%s: err=%v, esperaba wal_corrupt", name, err)
		}
	}
}

// El nodo sobre el WAL real: el voto sobrevive a un reinicio con ficheros de verdad.
func TestNodeVoteSurvivesRestartOnFileWAL(t *testing.T) {
	dir := t.TempDir()
	s := openWAL(t, dir)
	u := newUnit(t, s)
	u.n.Step("n4", Message{Type: MsgAppend, Term: 5, Entries: []Entry{cmd(1, 5, "x")}})
	u.n.Step("n2", Message{Type: MsgVote, Term: 5, LastLogIndex: 1, LastLogTerm: 5})
	if r := u.tr.take(); len(r) != 2 || !r[1].m.VoteGranted {
		t.Fatalf("debía conceder el voto: %+v", r)
	}
	s.Close()
	u2 := newUnit(t, openWAL(t, dir))
	if in := u2.n.Inspect(); in.Term != 5 || in.VotedFor != "n2" || len(in.Log) != 1 {
		t.Fatalf("recuperado: term=%d votedFor=%q log=%d", in.Term, in.VotedFor, len(in.Log))
	}
	u2.n.Step("n3", Message{Type: MsgVote, Term: 5, LastLogIndex: 1, LastLogTerm: 5})
	if r := u2.tr.take(); len(r) != 1 || r[0].m.VoteGranted {
		t.Fatalf("votó dos veces en el mandato 5 tras reiniciar: %+v", r)
	}
}

// Mide el coste real de un Save (write + fsync) en el disco donde se ejecuta.
// Es lo que RAFT.md §4 deja como suposición. Se activa con STORM_WAL_BENCH=1, y
// STORM_WAL_DIR apunta al volumen a medir (en el clúster: el de /data/db).
func TestWALFsyncLatencyReport(t *testing.T) {
	if os.Getenv("STORM_WAL_BENCH") == "" {
		t.Skip("define STORM_WAL_BENCH=1 para medir")
	}
	dir := os.Getenv("STORM_WAL_DIR")
	if dir == "" {
		dir = t.TempDir()
	}
	s := openWAL(t, filepath.Join(dir, "bench"))
	defer s.Close()
	const n = 500
	lat := make([]time.Duration, 0, n)
	for i := 1; i <= n; i++ {
		e := Entry{Index: uint64(i), Term: 1, Kind: KindCommand, Data: bytes.Repeat([]byte{'x'}, 200)}
		t0 := time.Now()
		if err := s.Save(&HardState{1, "n1"}, 0, []Entry{e}); err != nil {
			t.Fatal(err)
		}
		lat = append(lat, time.Since(t0))
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	t.Logf("Save (1 entrada de 200 B + estado duro) en %s: min=%v mediana=%v p95=%v p99=%v max=%v (n=%d)",
		dir, lat[0], lat[n/2], lat[n*95/100], lat[n*99/100], lat[n-1], n)
}
