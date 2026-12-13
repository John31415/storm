package raftnet

import (
	"bytes"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/John31415/storm/internal/httpx"
	"github.com/John31415/storm/internal/raft"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type inbox struct {
	mu   sync.Mutex
	got  []raft.Message
	from []string
}

func (b *inbox) step(from string, m raft.Message) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.got, b.from = append(b.got, m), append(b.from, from)
}

func (b *inbox) count() int { b.mu.Lock(); defer b.mu.Unlock(); return len(b.got) }

func receiver(t *testing.T, in *inbox) (addr string, stop func()) {
	t.Helper()
	auth := httpx.NewAuthenticator("tc", "tw", "tn")
	mux := http.NewServeMux()
	mux.Handle("POST "+Path, auth.Require(httpx.RoleNode)(Handler("n2", map[string]string{"n1": "x", "n2": "y"}, in.step, quiet)))
	srv := httptest.NewServer(mux)
	return srv.Listener.Addr().String(), srv.Close
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for i := 0; i < 400; i++ {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no se cumplió a tiempo: %s", what)
}

func TestMessagesTravelWithEntriesIntact(t *testing.T) {
	in := &inbox{}
	addr, stop := receiver(t, in)
	defer stop()
	tr := NewTransport("n1", map[string]string{"n1": "", "n2": addr}, "tn", time.Second, quiet)
	defer tr.Close()
	want := raft.Message{Type: raft.MsgAppend, Term: 7, PrevLogIndex: 3, PrevLogTerm: 2, LeaderCommit: 3, Seq: 9,
		Entries: []raft.Entry{{Index: 4, Term: 7, Kind: raft.KindCommand, Data: []byte{0, 1, 2, 255}}}}
	tr.Send("n2", want)
	waitFor(t, "entrega", func() bool { return in.count() == 1 })
	got := in.got[0]
	if in.from[0] != "n1" || got.Term != 7 || got.Seq != 9 || len(got.Entries) != 1 || !bytes.Equal(got.Entries[0].Data, []byte{0, 1, 2, 255}) {
		t.Fatalf("mensaje alterado en el camino: from=%s %+v", in.from[0], got)
	}
}

func TestHandlerRejectsBadAuthUnknownSenderAndBadBodies(t *testing.T) {
	in := &inbox{}
	addr, stop := receiver(t, in)
	defer stop()
	post := func(token, node, body string) int {
		req, _ := http.NewRequest("POST", "http://"+addr+Path, bytes.NewReader([]byte(body)))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		req.Header.Set(HeaderNode, node)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	ok := `{"type":"vote","term":1}`
	cases := []struct {
		name              string
		token, node, body string
		want              int
	}{
		{"sin token", "", "n1", ok, 401},
		{"token de cliente", "tc", "n1", ok, 403},
		{"token de worker", "tw", "n1", ok, 403},
		{"emisor desconocido", "tn", "n9", ok, 403},
		{"emisor soy yo", "tn", "n2", ok, 403},
		{"sin emisor", "tn", "", ok, 403},
		{"cuerpo ilegible", "tn", "n1", "no json", 422},
		{"tipo desconocido", "tn", "n1", `{"type":"x"}`, 422},
		{"válido", "tn", "n1", ok, 204},
	}
	for _, c := range cases {
		if got := post(c.token, c.node, c.body); got != c.want {
			t.Errorf("%s: %d, quería %d", c.name, got, c.want)
		}
	}
	if in.count() != 1 {
		t.Fatalf("solo el mensaje válido debía entregarse: %d", in.count())
	}
}

// Con el par caído, Send nunca bloquea y la cola descarta lo más viejo.
func TestSendNeverBlocksAndDropsOldestWhenPeerIsDown(t *testing.T) {
	tr := NewTransport("n1", map[string]string{"n1": "", "n2": "127.0.0.1:1"}, "tn", 50*time.Millisecond, quiet)
	defer tr.Close()
	done := make(chan struct{})
	go func() {
		for i := 0; i < 5000; i++ {
			tr.Send("n2", raft.Message{Type: raft.MsgAppend, Term: uint64(i)})
		}
		tr.Send("desconocido", raft.Message{Type: raft.MsgAppend}) // ignorado
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Send bloqueó con el par caído")
	}
	if tr.Dropped() == 0 {
		t.Fatal("debía haberse descartado algo con la cola llena")
	}
}

// Tras recuperarse el par (misma dirección), los mensajes NUEVOS llegan; el enviado
// mientras estaba caído pudo perderse, y Raft lo tolera.
func TestDeliveryResumesWhenPeerComesBack(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close() // el par empieza caído, en una dirección conocida
	tr := NewTransport("n1", map[string]string{"n1": "", "n2": addr}, "tn", 100*time.Millisecond, quiet)
	defer tr.Close()
	tr.Send("n2", raft.Message{Type: raft.MsgVote, Term: 1})
	time.Sleep(250 * time.Millisecond)

	in := &inbox{}
	auth := httpx.NewAuthenticator("tc", "tw", "tn")
	mux := http.NewServeMux()
	mux.Handle("POST "+Path, auth.Require(httpx.RoleNode)(Handler("n2", map[string]string{"n1": "x", "n2": "y"}, in.step, quiet)))
	srv := httptest.NewUnstartedServer(mux)
	if srv.Listener, err = net.Listen("tcp", addr); err != nil {
		t.Skipf("no se pudo reocupar el puerto %s: %v", addr, err)
	}
	srv.Start()
	defer srv.Close()
	waitFor(t, "entrega tras la recuperación", func() bool {
		tr.Send("n2", raft.Message{Type: raft.MsgVote, Term: 2})
		return in.count() > 0
	})
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.got[len(in.got)-1].Term != 2 {
		t.Fatalf("último mensaje: %+v", in.got[len(in.got)-1])
	}
}

func TestCloseStopsSenders(t *testing.T) {
	tr := NewTransport("n1", map[string]string{"n1": "", "n2": "127.0.0.1:1", "n3": "127.0.0.1:2"}, "tn", 50*time.Millisecond, quiet)
	done := make(chan struct{})
	go func() { tr.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Close no terminó")
	}
	tr.Send("n2", raft.Message{Type: raft.MsgVote}) // tras Close: no bloquea ni entra en pánico
}
