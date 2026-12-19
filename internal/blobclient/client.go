// Package blobclient es el cliente de réplicas de `store` (docs/STORE.md §4 y §5): el CLIENTE
// elige los store, escribe en RF=3 exacto y lee de cualquier réplica verificando el checksum.
// Lo usan el worker (artefactos y datasets) y blobctl; el api de Python (Bloque 5) reimplementa
// el mismo algoritmo con el mismo orden de candidatos.
package blobclient

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/John31415/storm/internal/clock"
	"github.com/John31415/storm/internal/store"
)

var ErrConflict = errors.New("blob_conflict: la clave existe con otro contenido en un store")

// ErrInsufficient: no se alcanzaron RF confirmaciones antes del plazo. Nada se registra en meta.
type ErrInsufficient struct {
	Key       string
	Confirmed []string
	Needed    int
	Last      error
}

func (e *ErrInsufficient) Error() string {
	return fmt.Sprintf("artifact_upload_failed: %s: %d/%d réplicas confirmadas %v (último error: %v)", e.Key, len(e.Confirmed), e.Needed, e.Confirmed, e.Last)
}

// ErrUnavailable: ninguna réplica pudo servir un blob con el checksum esperado.
type ErrUnavailable struct {
	Key  string
	Last error
}

func (e *ErrUnavailable) Error() string {
	return fmt.Sprintf("blob_unavailable: %s: ninguna réplica sirvió el blob (último error: %v)", e.Key, e.Last)
}

// Artifact tiene la forma de PROTOCOLO §5.5 (artifact del commit).
type Artifact struct {
	Key      string   `json:"key"`
	Checksum string   `json:"checksum"`
	Size     int64    `json:"size"`
	Replicas []string `json:"replicas"`
}

type Client struct {
	Self     string            // node_id local ("" si el cliente no vive en un nodo)
	Peers    map[string]string // node_id -> host:puerto de cada store
	Token    string
	HTTP     *http.Client  // nil = http.DefaultClient; los plazos van por contexto, no por Timeout
	RF       int           // factor de replicación (3)
	Transfer time.Duration // plazo de UNA transferencia
	Deadline time.Duration // plazo total de Put
	Retry    time.Duration // pausa entre ciclos de reintento de Put
	Clock    clock.Clock
}

// Validate comprueba que RF cabe en el clúster y que los plazos son positivos.
func (c *Client) Validate() error {
	switch {
	case c.RF < 1 || c.RF > len(c.Peers):
		return fmt.Errorf("blobclient: RF=%d no cabe en %d store", c.RF, len(c.Peers))
	case c.Transfer <= 0 || c.Deadline <= 0 || c.Retry <= 0:
		return errors.New("blobclient: Transfer, Deadline y Retry deben ser > 0")
	case c.Clock == nil:
		return errors.New("blobclient: falta Clock")
	}
	return nil
}

func (c *Client) http() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return http.DefaultClient
}

// Order devuelve los node_id candidatos para una clave: el nodo propio primero (el fichero ya
// está local, el primer PUT no cruza la red) y el resto por sha256(key ‖ 0 ‖ node_id)
// ascendente (rendezvous: determinista, sin estado compartido, reparte la carga).
func (c *Client) Order(key string) []string {
	type pair struct {
		id string
		h  [32]byte
	}
	var ps []pair
	for id := range c.Peers {
		if id == c.Self {
			continue
		}
		ps = append(ps, pair{id, sha256.Sum256([]byte(key + "\x00" + id))})
	}
	sort.Slice(ps, func(i, j int) bool {
		if d := bytes.Compare(ps[i].h[:], ps[j].h[:]); d != 0 {
			return d < 0
		}
		return ps[i].id < ps[j].id
	})
	out := make([]string, 0, len(c.Peers))
	if _, ok := c.Peers[c.Self]; ok {
		out = append(out, c.Self)
	}
	for _, p := range ps {
		out = append(out, p.id)
	}
	return out
}

func fileSum(p string) (string, int64, error) {
	f, err := os.Open(p)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	return "sha256:" + hex.EncodeToString(h.Sum(nil)), n, err
}

type putResult struct {
	id  string
	err error
}

// Put sube el fichero a RF store distintos y devuelve el artefacto con las réplicas que
// CONFIRMARON (201/200 tras fsync y publicación atómica en el store). Algoritmo (STORE.md §4):
// lanza en paralelo las confirmaciones que faltan sobre los primeros candidatos sin confirmar;
// un fallo pasa al siguiente candidato; agotados los candidatos espera Retry y reintenta los
// fallidos hasta Deadline. Un 409 (clave con otro contenido) es definitivo.
func (c *Client) Put(ctx context.Context, key, localPath string) (Artifact, error) {
	if !store.ValidKey(key) {
		return Artifact{}, fmt.Errorf("clave de blob inválida: %q", key)
	}
	sum, size, err := fileSum(localPath)
	if err != nil {
		return Artifact{}, fmt.Errorf("leer el fichero a subir: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, c.Deadline)
	defer cancel()
	order := c.Order(key)
	confirmed := map[string]bool{}
	var last error
	insufficient := func() error {
		var ids []string
		for _, id := range order {
			if confirmed[id] {
				ids = append(ids, id)
			}
		}
		return &ErrInsufficient{Key: key, Confirmed: ids, Needed: c.RF, Last: last}
	}
	for {
		var todo []string
		for _, id := range order {
			if !confirmed[id] {
				todo = append(todo, id)
			}
		}
		for len(todo) > 0 && len(confirmed) < c.RF && ctx.Err() == nil {
			need := c.RF - len(confirmed)
			batch := todo
			if len(batch) > need {
				batch = todo[:need]
			}
			todo = todo[len(batch):]
			results := make(chan putResult, len(batch))
			for _, id := range batch {
				go func(id string) { results <- putResult{id, c.putOne(ctx, id, key, localPath, sum, size)} }(id)
			}
			var conflict error
			for range batch {
				r := <-results
				switch {
				case r.err == nil:
					confirmed[r.id] = true
				case errors.Is(r.err, ErrConflict):
					conflict = r.err
				default:
					last = r.err
				}
			}
			if conflict != nil {
				return Artifact{}, conflict
			}
		}
		if len(confirmed) >= c.RF {
			break
		}
		if ctx.Err() != nil {
			if last == nil {
				last = ctx.Err()
			}
			return Artifact{}, insufficient()
		}
		select {
		case <-ctx.Done():
			if last == nil {
				last = ctx.Err()
			}
			return Artifact{}, insufficient()
		case <-c.Clock.After(c.Retry):
		}
	}
	art := Artifact{Key: key, Checksum: sum, Size: size}
	for _, id := range order {
		if confirmed[id] {
			art.Replicas = append(art.Replicas, id)
		}
	}
	return art, nil
}

func (c *Client) putOne(ctx context.Context, id, key, localPath, sum string, size int64) error {
	f, err := os.Open(localPath)
	if err != nil {
		return err
	}
	defer f.Close()
	rctx, cancel := context.WithTimeout(ctx, c.Transfer)
	defer cancel()
	req, err := http.NewRequestWithContext(rctx, http.MethodPut, "http://"+c.Peers[id]+"/v1/blobs/"+key, f)
	if err != nil {
		return err
	}
	req.ContentLength = size
	req.Header.Set("Authorization", "Bearer "+c.Token)
	req.Header.Set("X-Checksum", sum)
	resp, err := c.http().Do(req)
	if err != nil {
		return fmt.Errorf("%s: %w", id, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	switch {
	case resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated:
		return nil
	case resp.StatusCode == http.StatusConflict:
		return fmt.Errorf("%s: %w (%s)", id, ErrConflict, strings.TrimSpace(string(body)))
	}
	return fmt.Errorf("%s: http %d %s", id, resp.StatusCode, strings.TrimSpace(string(body)))
}

// Get deja en dst el blob con el checksum esperado. Si dst ya existe y coincide, no usa la red
// (caché por contenido: no puede estar obsoleta). Prueba primero las réplicas registradas
// (hint) y después el resto de los store, siempre en el orden de Order; cada descarga se
// verifica mientras se escribe y solo se publica con rename si el hash coincide.
func (c *Client) Get(ctx context.Context, key, checksum string, hint []string, dst string) error {
	if !store.ValidKey(key) {
		return fmt.Errorf("clave de blob inválida: %q", key)
	}
	if have, _, err := fileSum(dst); err == nil && have == checksum {
		return nil
	}
	order := c.Order(key)
	inHint := map[string]bool{}
	for _, id := range hint {
		inHint[id] = true
	}
	var cand []string
	for _, id := range order {
		if inHint[id] {
			cand = append(cand, id)
		}
	}
	for _, id := range order {
		if !inHint[id] {
			cand = append(cand, id)
		}
	}
	var last error
	for _, id := range cand {
		if ctx.Err() != nil {
			last = ctx.Err()
			break
		}
		if last = c.getOne(ctx, id, key, checksum, dst); last == nil {
			return nil
		}
	}
	return &ErrUnavailable{Key: key, Last: last}
}

func (c *Client) getOne(ctx context.Context, id, key, checksum, dst string) (err error) {
	rctx, cancel := context.WithTimeout(ctx, c.Transfer)
	defer cancel()
	req, err := http.NewRequestWithContext(rctx, http.MethodGet, "http://"+c.Peers[id]+"/v1/blobs/"+key, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	resp, err := c.http().Do(req)
	if err != nil {
		return fmt.Errorf("%s: %w", id, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		return fmt.Errorf("%s: http %d %s", id, resp.StatusCode, strings.TrimSpace(string(b)))
	}
	dir := filepath.Dir(dst)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".part-*")
	if err != nil {
		return err
	}
	defer func() {
		tmp.Close()
		if err != nil {
			os.Remove(tmp.Name())
		}
	}()
	h := sha256.New()
	if _, err = io.Copy(io.MultiWriter(tmp, h), resp.Body); err != nil {
		return fmt.Errorf("%s: %w", id, err)
	}
	if got := "sha256:" + hex.EncodeToString(h.Sum(nil)); got != checksum {
		return fmt.Errorf("%s: checksum_mismatch: sirvió %s, se esperaba %s", id, got, checksum)
	}
	if err = tmp.Sync(); err != nil {
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), dst); err != nil {
		return err
	}
	if d, derr := os.Open(dir); derr == nil {
		_ = d.Sync()
		d.Close()
	}
	return nil
}
