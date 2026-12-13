package meta

import (
	"context"

	"github.com/John31415/storm/internal/raft"
)

// Replica es lo que la capa HTTP necesita de Raft. Existe para probar los
// handlers con una réplica falsa y deterministas; RaftReplica es la real.
type Replica interface {
	// Propose replica un comando y devuelve el resultado de Apply (un meta.Result).
	// ErrLeadershipLost y ErrTimeout dejan el resultado DESCONOCIDO (RAFT.md §11).
	Propose(ctx context.Context, data []byte) (any, error)
	// Read ejecuta fn con lectura linealizable (ReadIndex) sobre el estado.
	Read(ctx context.Context, fn func()) error
	// ReadStale ejecuta fn sobre el estado local sin confirmar liderazgo (diagnóstico).
	ReadStale(fn func())
	Status() raft.Status
}

// RaftReplica adapta un raft.Node: convierte los callbacks (que corren dentro del
// cerrojo del nodo) en canales con capacidad 1, de modo que nunca bloquean al nodo.
type RaftReplica struct{ Node *raft.Node }

func (r RaftReplica) Propose(ctx context.Context, data []byte) (any, error) {
	type out struct {
		v   any
		err error
	}
	ch := make(chan out, 1)
	r.Node.Propose(data, func(v any, err error) { ch <- out{v, err} })
	select {
	case o := <-ch:
		return o.v, o.err
	case <-ctx.Done():
		return nil, ctx.Err() // el cliente se fue; la propuesta sigue su curso
	}
}

func (r RaftReplica) Read(ctx context.Context, fn func()) error {
	ch := make(chan error, 1)
	r.Node.Read(fn, func(err error) { ch <- err })
	select {
	case err := <-ch:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r RaftReplica) ReadStale(fn func()) { r.Node.ReadStale(fn) }
func (r RaftReplica) Status() raft.Status { return r.Node.Status() }
