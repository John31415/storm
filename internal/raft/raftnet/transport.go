// Package raftnet es el Transport de Raft sobre net/http (RAFT.md §3): un POST por
// mensaje, de un solo sentido. Las respuestas de Raft (vote_resp, append_resp) son
// mensajes aparte que el receptor envía por el mismo mecanismo, igual que en simnet,
// así que el núcleo no distingue una red de la otra.
//
// Las goroutines de este paquete hacen solo E/S: una por par, con una cola acotada.
// Una cola llena descarta lo MÁS VIEJO (un latido atrasado no sirve), lo que Raft
// tolera igual que cualquier pérdida de mensajes.
package raftnet

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/John31415/storm/internal/httpx"
	"github.com/John31415/storm/internal/raft"
)

const (
	// Path es la ruta interna (rol node).
	Path = "/raft/v1/message"
	// HeaderNode lleva el node_id del emisor. Límite honesto: el token de rol `node`
	// es compartido, así que autentica «un nodo», no «este nodo» (PROTOCOLO §2).
	HeaderNode = "X-Storm-Node"

	queueSize = 64
)

type Transport struct {
	self    string
	peers   map[string]string
	token   string
	timeout time.Duration
	log     *slog.Logger
	client  *http.Client

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	queues map[string]chan raft.Message

	dropped atomic.Int64
}

// NewTransport crea el transporte y arranca una goroutine de envío por par.
// peers: node_id -> host:puerto (puede incluir a self; se ignora).
func NewTransport(self string, peers map[string]string, nodeToken string, rpcTimeout time.Duration, log *slog.Logger) *Transport {
	if rpcTimeout <= 0 {
		panic("raftnet: el timeout de RPC debe ser explícito y > 0")
	}
	ctx, cancel := context.WithCancel(context.Background())
	t := &Transport{
		self: self, peers: peers, token: nodeToken, timeout: rpcTimeout, log: log,
		ctx: ctx, cancel: cancel, queues: map[string]chan raft.Message{},
		client: &http.Client{Transport: &http.Transport{
			MaxIdleConnsPerHost: 2, IdleConnTimeout: 30 * time.Second,
			DialContext: (&net.Dialer{Timeout: rpcTimeout}).DialContext,
		}},
	}
	ids := make([]string, 0, len(peers))
	for id := range peers {
		if id != self {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	for _, id := range ids {
		q := make(chan raft.Message, queueSize)
		t.queues[id] = q
		t.wg.Add(1)
		go t.run(id, peers[id], q)
	}
	return t
}

// Send encola sin bloquear. Si la cola está llena descarta el mensaje más viejo.
func (t *Transport) Send(to string, m raft.Message) {
	q, ok := t.queues[to]
	if !ok {
		return
	}
	for i := 0; i < 2; i++ {
		select {
		case q <- m:
			return
		default:
			select { // cola llena: fuera el más viejo
			case <-q:
				t.dropped.Add(1)
			default:
			}
		}
	}
	t.dropped.Add(1)
}

// Dropped cuenta los mensajes descartados por cola llena (diagnóstico).
func (t *Transport) Dropped() int64 { return t.dropped.Load() }

// Close detiene los envíos y espera a las goroutines.
func (t *Transport) Close() {
	t.cancel()
	t.wg.Wait()
	t.client.CloseIdleConnections()
}

func (t *Transport) run(peer, addr string, q chan raft.Message) {
	defer t.wg.Done()
	url := "http://" + addr + Path
	failing := false
	for {
		select {
		case <-t.ctx.Done():
			return
		case m := <-q:
			err := t.post(url, m)
			switch {
			case err != nil && !failing:
				failing = true
				t.log.Warn("raft_peer_unreachable", "peer", peer, "error", err.Error()) // una vez por corte
			case err == nil && failing:
				failing = false
				t.log.Info("raft_peer_reachable", "peer", peer)
			}
		}
	}
}

func (t *Transport) post(url string, m raft.Message) error {
	body, err := json.Marshal(m)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(t.ctx, t.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+t.token)
	req.Header.Set(HeaderNode, t.self)
	resp, err := t.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusNoContent {
		return &httpx.APIError{Status: resp.StatusCode, Code: "raft_post_rejected"}
	}
	return nil
}

// Handler recibe un mensaje de un par y lo entrega a step. Debe montarse detrás de
// la autenticación de rol node. Responde 204; los errores de formato, 4xx.
func Handler(self string, peers map[string]string, step func(from string, m raft.Message), log *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		from := r.Header.Get(HeaderNode)
		if _, ok := peers[from]; !ok || from == self {
			httpx.WriteError(w, http.StatusForbidden, "unknown_node", "emisor desconocido: "+from)
			return
		}
		var m raft.Message
		if err := httpx.DecodeJSON(w, r, &m); err != nil {
			httpx.WriteError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
			return
		}
		switch m.Type {
		case raft.MsgVote, raft.MsgVoteResp, raft.MsgAppend, raft.MsgAppendResp:
		default:
			httpx.WriteError(w, http.StatusUnprocessableEntity, "validation_error", "tipo de mensaje desconocido")
			return
		}
		step(from, m)
		w.WriteHeader(http.StatusNoContent)
	})
}
