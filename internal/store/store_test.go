package store_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/John31415/storm/internal/clock"
	"github.com/John31415/storm/internal/store"
)

func sum(b []byte) string { h := sha256.Sum256(b); return "sha256:" + hex.EncodeToString(h[:]) }

func open(t *testing.T, root string, h store.Hooks) (*store.Store, *clock.Manual) {
	t.Helper()
	clk := clock.NewManual(time.Unix(1_800_000_000, 0))
	s, err := store.Open(store.Options{Root: root, Clock: clk, Hooks: h})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return s, clk
}

func blobPath(root, key string) string { return filepath.Join(root, "blobs", filepath.FromSlash(key)) }

func readAll(t *testing.T, s *store.Store, key string) []byte {
	t.Helper()
	rc, _, err := s.Get(key)
	if err != nil {
		t.Fatalf("Get(%s): %v", key, err)
	}
	defer rc.Close()
	b, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("leer %s: %v", key, err)
	}
	return b
}

func leftovers(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	_ = filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() && strings.HasPrefix(info.Name(), ".tmp-") {
			out = append(out, p)
		}
		return nil
	})
	return out
}

func TestPutGetRoundTripAndIdempotence(t *testing.T) {
	root := t.TempDir()
	s, _ := open(t, root, nil)
	data := []byte("hola modelo")
	created, err := s.Put("models/j1/1/model.joblib", sum(data), bytes.NewReader(data))
	if err != nil || !created {
		t.Fatalf("primer Put: created=%v err=%v", created, err)
	}
	created, err = s.Put("models/j1/1/model.joblib", sum(data), bytes.NewReader(data))
	if err != nil || created {
		t.Fatalf("Put repetido debe ser idempotente: created=%v err=%v", created, err)
	}
	if got := readAll(t, s, "models/j1/1/model.joblib"); !bytes.Equal(got, data) {
		t.Fatalf("contenido distinto: %q", got)
	}
	info, err := s.Stat("models/j1/1/model.joblib")
	if err != nil || info.Size != int64(len(data)) || info.Checksum != sum(data) {
		t.Fatalf("Stat: %+v %v", info, err)
	}
}

func TestPutConflictKeepsOriginal(t *testing.T) {
	s, _ := open(t, t.TempDir(), nil)
	a, b := []byte("AAAA"), []byte("BBBB")
	if _, err := s.Put("k/x", sum(a), bytes.NewReader(a)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put("k/x", sum(b), bytes.NewReader(b)); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("esperaba ErrConflict, got %v", err)
	}
	if got := readAll(t, s, "k/x"); !bytes.Equal(got, a) {
		t.Fatalf("el original cambió: %q", got)
	}
}

func TestPutChecksumMismatchLeavesNothing(t *testing.T) {
	root := t.TempDir()
	s, _ := open(t, root, nil)
	data := []byte("contenido real")
	_, err := s.Put("k/y", sum([]byte("otro")), bytes.NewReader(data))
	if !errors.Is(err, store.ErrChecksumMismatch) {
		t.Fatalf("esperaba ErrChecksumMismatch, got %v", err)
	}
	if _, err := s.Stat("k/y"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("no debe quedar blob visible: %v", err)
	}
	if l := leftovers(t, root); len(l) != 0 {
		t.Fatalf("temporales sin limpiar tras un error ordinario: %v", l)
	}
}

func TestInvalidKeys(t *testing.T) {
	s, _ := open(t, t.TempDir(), nil)
	for _, k := range []string{"", "../x", "a//b", "A/b", "a/./b", "/a", "a/..", "a/.tmp-x", "a/.corrupt-1", "a b"} {
		if store.ValidKey(k) {
			t.Errorf("ValidKey(%q) debe ser false", k)
		}
		if _, err := s.Put(k, sum(nil), bytes.NewReader(nil)); !errors.Is(err, store.ErrInvalidKey) {
			t.Errorf("Put(%q): esperaba ErrInvalidKey, got %v", k, err)
		}
		if _, err := s.Stat(k); !errors.Is(err, store.ErrInvalidKey) {
			t.Errorf("Stat(%q): esperaba ErrInvalidKey, got %v", k, err)
		}
	}
	for _, k := range []string{"datasets/d1/data", "models/j-1/2/model.joblib", "a", "a.b_c-d/e"} {
		if !store.ValidKey(k) {
			t.Errorf("ValidKey(%q) debe ser true", k)
		}
	}
}

// I1: 50 Put concurrentes de dos contenidos a la misma clave. Exactamente un contenido gana;
// un único Put "crea"; los del otro contenido reciben ErrConflict. Correr con -race.
func TestConcurrentConflictingPutsI1(t *testing.T) {
	root := t.TempDir()
	s, _ := open(t, root, nil)
	contents := [][]byte{bytes.Repeat([]byte("A"), 70_000), bytes.Repeat([]byte("B"), 70_000)}
	const n = 50
	type res struct {
		which   int
		created bool
		err     error
	}
	out := make([]res, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c := contents[i%2]
			cr, err := s.Put("race/k", sum(c), bytes.NewReader(c))
			out[i] = res{i % 2, cr, err}
		}(i)
	}
	wg.Wait()
	got := readAll(t, s, "race/k")
	winner := 0
	if !bytes.Equal(got, contents[0]) {
		winner = 1
		if !bytes.Equal(got, contents[1]) {
			t.Fatal("el contenido final no es ninguno de los dos (blob mezclado)")
		}
	}
	created := 0
	for i, r := range out {
		switch {
		case r.which == winner && r.err != nil:
			t.Errorf("put %d del ganador falló: %v", i, r.err)
		case r.which != winner && !errors.Is(r.err, store.ErrConflict):
			t.Errorf("put %d del perdedor: esperaba ErrConflict, got %v", i, r.err)
		}
		if r.created {
			created++
		}
	}
	if created != 1 {
		t.Fatalf("exactamente un Put debe crear el blob, got %d", created)
	}
	if l := leftovers(t, root); len(l) != 0 {
		t.Fatalf("temporales sin limpiar: %v", l)
	}
}

type crashAt struct {
	point string
	fired bool
}

func (c *crashAt) At(p string) error {
	if p == c.point && !c.fired {
		c.fired = true
		return store.ErrSimulatedCrash
	}
	return nil
}

// I2: caída en cada punto de Put; tras «reiniciar» (reabrir la raíz) el blob no existe o está
// íntegro, no quedan temporales, y reintentar el Put converge.
func TestCrashPointsI2(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789abcdef"), 20_000) // 320 KB: más de un trozo
	cases := []struct {
		point      string
		mustExist  bool // ¿el blob debe quedar visible tras reiniciar?
		mayExist   bool
		retryFresh bool // el reintento debe «crear» (no existía)
	}{
		{store.PointCopying, false, false, true},
		{store.PointBodyCopied, false, false, true},
		{store.PointSynced, false, false, true},
		{store.PointLinked, true, true, false},
		{store.PointTmpRemoved, true, true, false},
	}
	for _, c := range cases {
		t.Run(c.point, func(t *testing.T) {
			root := t.TempDir()
			s1, _ := open(t, root, &crashAt{point: c.point})
			_, err := s1.Put("models/j/1/m", sum(data), bytes.NewReader(data))
			if !errors.Is(err, store.ErrSimulatedCrash) {
				t.Fatalf("esperaba la caída simulada, got %v", err)
			}
			s2, _ := open(t, root, nil) // reinicio
			if l := leftovers(t, root); len(l) != 0 {
				t.Fatalf("Open debe limpiar temporales: %v", l)
			}
			info, err := s2.Stat("models/j/1/m")
			switch {
			case errors.Is(err, store.ErrNotFound):
				if c.mustExist {
					t.Fatal("el blob debía estar visible (link ya hecho)")
				}
			case err != nil:
				t.Fatalf("Stat: %v", err)
			default:
				if !c.mayExist {
					t.Fatal("el blob no debía ser visible antes del link")
				}
				if info.Checksum != sum(data) || !bytes.Equal(readAll(t, s2, "models/j/1/m"), data) {
					t.Fatal("blob visible pero no íntegro")
				}
			}
			created, err := s2.Put("models/j/1/m", sum(data), bytes.NewReader(data))
			if err != nil || created != c.retryFresh {
				t.Fatalf("reintento: created=%v (esperado %v) err=%v", created, c.retryFresh, err)
			}
			if !bytes.Equal(readAll(t, s2, "models/j/1/m"), data) {
				t.Fatal("contenido distinto tras el reintento")
			}
		})
	}
}

// I3: un byte del cuerpo volteado en disco (mismo tamaño, mtime restaurado) lo detecta Get;
// el blob se aparta (cuarentena) y desaparece de Stat e Inventory.
func TestGetDetectsCorruptionI3(t *testing.T) {
	root := t.TempDir()
	s, _ := open(t, root, nil)
	data := []byte("modelo de prueba, 32 bytes!!!!!!")
	if _, err := s.Put("m/k", sum(data), bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	p := blobPath(root, "m/k")
	st, _ := os.Stat(p)
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xFF // un byte del cuerpo; mismo tamaño
	if err := os.WriteFile(p, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(p, st.ModTime(), st.ModTime()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Get("m/k"); !errors.Is(err, store.ErrCorrupt) {
		t.Fatalf("esperaba ErrCorrupt, got %v", err)
	}
	if _, err := s.Stat("m/k"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("tras la cuarentena Stat debe dar ErrNotFound, got %v", err)
	}
	inv, _ := s.Inventory("")
	for _, e := range inv {
		if e.Key == "m/k" {
			t.Fatal("un blob en cuarentena no puede aparecer en el inventario")
		}
	}
	matches, _ := filepath.Glob(filepath.Join(filepath.Dir(p), ".corrupt-*"))
	if len(matches) != 1 {
		t.Fatalf("esperaba 1 fichero en cuarentena, hay %d", len(matches))
	}
}

func TestDeleteRequiresMatchingChecksum(t *testing.T) {
	s, _ := open(t, t.TempDir(), nil)
	data := []byte("borrar")
	if _, err := s.Put("d/k", sum(data), bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete("d/k", sum([]byte("otro"))); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("checksum distinto: esperaba ErrConflict, got %v", err)
	}
	if _, err := s.Stat("d/k"); err != nil {
		t.Fatalf("no debía borrarse: %v", err)
	}
	if err := s.Delete("d/k", sum(data)); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete("d/k", sum(data)); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("borrar lo ausente: esperaba ErrNotFound, got %v", err)
	}
}

func TestInventoryAgeUsesInjectedClockAndFiltersPrefix(t *testing.T) {
	root := t.TempDir()
	s, clk := open(t, root, nil)
	for _, k := range []string{"models/j1/1/m", "datasets/d1/data"} {
		d := []byte("x" + k)
		if _, err := s.Put(k, sum(d), bytes.NewReader(d)); err != nil {
			t.Fatal(err)
		}
	}
	old := clk.Now().Add(-90 * time.Second)
	if err := os.Chtimes(blobPath(root, "models/j1/1/m"), old, old); err != nil {
		t.Fatal(err)
	}
	// ruido que el inventario no debe listar
	_ = os.WriteFile(filepath.Join(root, "blobs", "models", ".tmp-zzz"), []byte("t"), 0o644)
	inv, err := s.Inventory("models/")
	if err != nil {
		t.Fatal(err)
	}
	if len(inv) != 1 || inv[0].Key != "models/j1/1/m" {
		t.Fatalf("inventario con prefijo: %+v", inv)
	}
	if inv[0].AgeMS != 90_000 {
		t.Fatalf("age_ms = %d, esperaba 90000 (reloj inyectado)", inv[0].AgeMS)
	}
	all, _ := s.Inventory("")
	if len(all) != 2 {
		t.Fatalf("inventario completo: %+v", all)
	}
	if all[0].Key > all[1].Key {
		t.Fatalf("el inventario debe salir ordenado por clave: %v", fmt.Sprint(all))
	}
}
