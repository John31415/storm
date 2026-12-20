// Comando blobctl: herramienta de línea de comandos para sembrar y comprobar blobs desde DENTRO
// de un contenedor del clúster (los store no se publican al host). Es el equivalente Go
// temporal del `api` de Python (Bloque 5): usa el MISMO cliente de réplicas que el worker.
//
//	blobctl put <key> <fichero>                      sube a RF store y imprime el artefacto (JSON)
//	blobctl get <key> <sha256:...> <destino>         descarga verificando el checksum
//	blobctl ls <node_id> [prefijo]                   inventario de un store (rol node)
//	blobctl seed-dataset -id ID -name N -file F [-format csv] [-path P]
//	                                                 sube F a datasets/<ID>/data y lo registra en meta
//
// Entorno: STORM_NODE_ID, STORM_STORE_PEERS, STORM_META_PEERS, STORM_TOKEN_CLIENT (put/get/seed),
// STORM_TOKEN_NODE (ls) y los STORM_STORE_* de internal/blobclient.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/John31415/storm/internal/blobclient"
	"github.com/John31415/storm/internal/clock"
	"github.com/John31415/storm/internal/config"
)

func die(format string, a ...any) {
	fmt.Fprintf(os.Stderr, "blobctl: "+format+"\n", a...)
	os.Exit(1)
}

// tokenFor elige el rol según el espacio de claves (PROTOCOLO §2 y STORE.md §8): el worker escribe
// models/*, el client escribe datasets/*; cualquier otra clave solo la admite el rol node.
func tokenFor(key string) string {
	switch {
	case strings.HasPrefix(key, "models/"):
		return os.Getenv("STORM_TOKEN_WORKER")
	case strings.HasPrefix(key, "datasets/"):
		return os.Getenv("STORM_TOKEN_CLIENT")
	}
	return os.Getenv("STORM_TOKEN_NODE")
}

func newClient(token string) *blobclient.Client {
	peers, err := config.ParsePeers(os.Getenv("STORM_STORE_PEERS"))
	if err != nil || len(peers) == 0 {
		die("STORM_STORE_PEERS inválido o vacío: %v", err)
	}
	s, err := blobclient.LoadSettings(os.Getenv)
	if err != nil {
		die("%v", err)
	}
	c := &blobclient.Client{Self: os.Getenv("STORM_NODE_ID"), Peers: peers, Token: token, RF: s.RF,
		Transfer: s.Transfer, Deadline: s.Deadline, Retry: s.Retry, Clock: clock.Real{}}
	if err := c.Validate(); err != nil {
		die("%v", err)
	}
	return c
}

func main() {
	if len(os.Args) < 2 {
		die("uso: blobctl put|get|ls|seed-dataset ... (ver el comentario de cmd/blobctl/main.go)")
	}
	ctx := context.Background()
	switch os.Args[1] {
	case "put":
		if len(os.Args) != 4 {
			die("uso: blobctl put <key> <fichero>")
		}
		art, err := newClient(tokenFor(os.Args[2])).Put(ctx, os.Args[2], os.Args[3])
		if err != nil {
			die("%v", err)
		}
		_ = json.NewEncoder(os.Stdout).Encode(art)
	case "get":
		if len(os.Args) != 5 {
			die("uso: blobctl get <key> <sha256:...> <destino>")
		}
		if err := newClient(os.Getenv("STORM_TOKEN_CLIENT")).Get(ctx, os.Args[2], os.Args[3], nil, os.Args[4]); err != nil {
			die("%v", err)
		}
	case "ls":
		ls(os.Args[2:])
	case "seed-dataset":
		seed(ctx, os.Args[2:])
	default:
		die("subcomando desconocido: %s", os.Args[1])
	}
}

func ls(args []string) {
	if len(args) < 1 {
		die("uso: blobctl ls <node_id> [prefijo]")
	}
	peers, err := config.ParsePeers(os.Getenv("STORM_STORE_PEERS"))
	if err != nil {
		die("%v", err)
	}
	addr, ok := peers[args[0]]
	if !ok {
		die("store desconocido: %s", args[0])
	}
	prefix := ""
	if len(args) > 1 {
		prefix = args[1]
	}
	req, _ := http.NewRequest(http.MethodGet, "http://"+addr+"/v1/inventory?prefix="+prefix, nil)
	req.Header.Set("Authorization", "Bearer "+os.Getenv("STORM_TOKEN_NODE"))
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		die("%v", err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		die("http %d: %s", resp.StatusCode, b)
	}
	os.Stdout.Write(b)
}

func seed(ctx context.Context, args []string) {
	fs := flag.NewFlagSet("seed-dataset", flag.ExitOnError)
	id := fs.String("id", "", "id del dataset")
	name := fs.String("name", "", "nombre único del dataset")
	file := fs.String("file", "", "fichero local")
	format := fs.String("format", "csv", "formato")
	rel := fs.String("path", "", "ruta lógica (por defecto el nombre del fichero)")
	_ = fs.Parse(args)
	if *id == "" || *name == "" || *file == "" {
		die("seed-dataset exige -id, -name y -file")
	}
	if *rel == "" {
		*rel = filepath.Base(*file)
	}
	art, err := newClient(os.Getenv("STORM_TOKEN_CLIENT")).Put(ctx, "datasets/"+*id+"/data", *file)
	if err != nil {
		die("subida: %v", err)
	}
	body, _ := json.Marshal(map[string]any{"id": *id, "name": *name, "path": *rel, "format": *format, "size_bytes": art.Size,
		"checksum": art.Checksum, "blob_key": art.Key, "replicas": art.Replicas})
	peers, err := config.ParsePeers(os.Getenv("STORM_META_PEERS"))
	if err != nil || len(peers) == 0 {
		die("STORM_META_PEERS inválido: %v", err)
	}
	ids := make([]string, 0, len(peers))
	for n := range peers {
		ids = append(ids, n)
	}
	sort.Strings(ids)
	var last string
	for _, n := range ids { // not_leader / red ⇒ siguiente; 2xx y 4xx son definitivos
		req, _ := http.NewRequest(http.MethodPost, "http://"+peers[n]+"/v1/datasets", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+os.Getenv("STORM_TOKEN_CLIENT"))
		req.Header.Set("Content-Type", "application/json")
		resp, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
		if err != nil {
			last = fmt.Sprintf("%s: %v", n, err)
			continue
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		switch {
		case resp.StatusCode == 200 || resp.StatusCode == 201:
			fmt.Printf("dataset %s registrado (http %d) réplicas=%v checksum=%s\n", *id, resp.StatusCode, art.Replicas, art.Checksum)
			return
		case resp.StatusCode == 503:
			last = fmt.Sprintf("%s: %s", n, b)
		default:
			die("meta rechazó el dataset: http %d %s", resp.StatusCode, b)
		}
	}
	die("ningún meta aceptó el dataset: %s", last)
}
