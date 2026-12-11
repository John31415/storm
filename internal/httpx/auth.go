// Package httpx reúne el transporte común: autenticación por rol, request id,
// errores con el formato del contrato, servidor con apagado ordenado y cliente
// con timeouts explícitos. Solo net/http de la stdlib.
package httpx

import (
	"context"
	"crypto/subtle"
	"net/http"
	"strings"
)

// Role es el rol del token presentado (PROTOCOLO §2).
type Role string

const (
	RoleClient Role = "client"
	RoleWorker Role = "worker"
	RoleNode   Role = "node"
)

// Authenticator asocia cada token a un rol. Un token vacío nunca autentica.
type Authenticator struct{ tokens map[Role]string }

func NewAuthenticator(client, worker, node string) *Authenticator {
	return &Authenticator{tokens: map[Role]string{RoleClient: client, RoleWorker: worker, RoleNode: node}}
}

// RoleOf devuelve el rol del token de la petición. Compara en tiempo constante
// y recorre siempre todos los roles.
func (a *Authenticator) RoleOf(r *http.Request) (Role, bool) {
	h := r.Header.Get("Authorization")
	token, ok := strings.CutPrefix(h, "Bearer ")
	if !ok || token == "" {
		return "", false
	}
	var found Role
	for _, role := range []Role{RoleClient, RoleWorker, RoleNode} {
		want := a.tokens[role]
		if want != "" && subtle.ConstantTimeCompare([]byte(token), []byte(want)) == 1 {
			found = role
		}
	}
	return found, found != ""
}

type roleKey struct{}

// RoleFrom devuelve el rol autenticado de la petición, si lo hay.
func RoleFrom(ctx context.Context) (Role, bool) {
	r, ok := ctx.Value(roleKey{}).(Role)
	return r, ok
}

// Require protege un handler: 401 si falta o es inválido el token, 403 si el
// rol existe pero no está permitido.
func (a *Authenticator) Require(roles ...Role) func(http.Handler) http.Handler {
	allowed := map[Role]bool{}
	for _, r := range roles {
		allowed[r] = true
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			role, ok := a.RoleOf(r)
			if !ok {
				WriteError(w, http.StatusUnauthorized, "unauthenticated", "token ausente o inválido")
				return
			}
			if !allowed[role] {
				WriteError(w, http.StatusForbidden, "forbidden", "el rol "+string(role)+" no puede usar este endpoint")
				return
			}
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), roleKey{}, role)))
		})
	}
}
