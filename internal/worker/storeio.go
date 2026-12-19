package worker

import (
	"context"
	"fmt"
	"path"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/John31415/storm/internal/blobclient"
)

// StoreSink implementa ArtifactSink sobre `store` (docs/STORE.md §4): sube el modelo a RF store
// distintos y devuelve solo las réplicas que confirmaron. Si no se alcanzan RF, devuelve error
// y el agente hace fail con artifact_upload_failed SIN enviar commit.
type StoreSink struct{ C *blobclient.Client }

func (s StoreSink) Put(ctx context.Context, key, localPath string) (Artifact, error) {
	a, err := s.C.Put(ctx, key, localPath)
	if err != nil {
		return Artifact{}, err
	}
	return Artifact{Key: a.Key, Checksum: a.Checksum, Size: a.Size, Replicas: a.Replicas}, nil
}

var safeName = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// StoreDatasets implementa DatasetSource sobre `store`: descarga el blob al caché del nodo
// (Root/.storm-cache/<id>/<sha256>.<format>) verificando el checksum; si ya está, no usa la red.
// El runner lee el fichero por la ruta relativa que devuelve. El caché no se recolecta (deuda).
type StoreDatasets struct {
	C    *blobclient.Client
	Root string
}

func (s StoreDatasets) Materialize(ctx context.Context, d DatasetRef) (string, error) {
	if d.BlobKey == "" || d.Checksum == "" {
		return "", fmt.Errorf("dataset %s sin blob replicado (registrado por ruta): siembre con blobctl", d.ID)
	}
	if !safeName.MatchString(d.ID) {
		return "", fmt.Errorf("id de dataset no apto para el caché: %q", d.ID)
	}
	format := d.Format
	if !safeName.MatchString(format) {
		format = "data"
	}
	rel := path.Join(".storm-cache", d.ID, strings.TrimPrefix(d.Checksum, "sha256:")+"."+format)
	if err := s.C.Get(ctx, d.BlobKey, d.Checksum, d.Replicas, filepath.Join(s.Root, filepath.FromSlash(rel))); err != nil {
		return "", err
	}
	return rel, nil
}
