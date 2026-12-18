package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
)

// PROVISIONAL (Bloque 3): hasta que exista `store` (Bloque 4), el artefacto se guarda en el
// disco del PROPIO nodo y se reporta replicas=[node_id]. No es durable ante la pérdida de
// ese nodo y los demás nodos no pueden leerlo. Declarado en WORKERS.md §8.

var keyRe = regexp.MustCompile(`^[a-z0-9._-]+(/[a-z0-9._-]+)*$`)

// ValidKey aplica PROTOCOLO §6: segmentos [a-z0-9._-] separados por «/», sin «..».
func ValidKey(key string) bool {
	if !keyRe.MatchString(key) {
		return false
	}
	for _, seg := range strings.Split(key, "/") {
		if seg == ".." || seg == "." {
			return false
		}
	}
	return true
}

// LocalSink implementa ArtifactSink sobre Root (STORM_ARTIFACTS_ROOT).
type LocalSink struct{ Root, NodeID string }

func fileSHA256(p string) (sum string, size int64, err error) {
	f, err := os.Open(p)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	size, err = io.Copy(h, f)
	return "sha256:" + hex.EncodeToString(h.Sum(nil)), size, err
}

func (s LocalSink) Put(ctx context.Context, key, localPath string) (Artifact, error) {
	if !ValidKey(key) {
		return Artifact{}, fmt.Errorf("clave de artefacto inválida: %q", key)
	}
	sum, size, err := fileSHA256(localPath)
	if err != nil {
		return Artifact{}, fmt.Errorf("leer el modelo: %w", err)
	}
	dst := filepath.Join(s.Root, filepath.FromSlash(key))
	art := Artifact{Key: key, Checksum: sum, Size: size, Replicas: []string{s.NodeID}}
	if have, _, err := fileSHA256(dst); err == nil { // blobs inmutables
		if have == sum {
			return art, nil // idempotente
		}
		return Artifact{}, errors.New("blob_conflict: la clave existe con otro contenido")
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return Artifact{}, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(dst), ".put-*")
	if err != nil {
		return Artifact{}, err
	}
	defer os.Remove(tmp.Name()) // no-op tras el rename
	src, err := os.Open(localPath)
	if err != nil {
		tmp.Close()
		return Artifact{}, err
	}
	defer src.Close()
	if _, err := io.Copy(tmp, src); err != nil {
		tmp.Close()
		return Artifact{}, err
	}
	if err := tmp.Sync(); err != nil { // fsync antes de publicar
		tmp.Close()
		return Artifact{}, err
	}
	if err := tmp.Close(); err != nil {
		return Artifact{}, err
	}
	if err := os.Rename(tmp.Name(), dst); err != nil {
		return Artifact{}, err
	}
	if d, err := os.Open(filepath.Dir(dst)); err == nil { // fsync del directorio
		_ = d.Sync()
		d.Close()
	}
	return art, nil
}

// LocalDatasets implementa DatasetSource: comprueba que el fichero existe bajo Root
// (STORM_DATASETS_ROOT); el runner lo lee por ruta relativa. Provisional (ver arriba).
type LocalDatasets struct{ Root string }

func (l LocalDatasets) Materialize(_ context.Context, d DatasetRef) (string, error) {
	rel := path.Clean(filepath.ToSlash(d.Path))
	if d.Path == "" || path.IsAbs(rel) || rel == ".." || strings.HasPrefix(rel, "../") {
		return "", fmt.Errorf("ruta de dataset inválida: %q", d.Path)
	}
	st, err := os.Stat(filepath.Join(l.Root, filepath.FromSlash(rel)))
	if err != nil || st.IsDir() {
		return "", fmt.Errorf("dataset no disponible: %q", rel)
	}
	return rel, nil
}
