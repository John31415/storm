// Package ids genera identificadores. Un ID lógico no es un PID ni una
// dirección de red (m00 §3): aquí solo se crean los lógicos.
package ids

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
)

func randomBytes(n int) []byte {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic("ids: sin fuente de aleatoriedad: " + err.Error())
	}
	return b
}

// NewUUID devuelve un UUIDv4 (RFC 4122) en forma canónica.
func NewUUID() string {
	b := randomBytes(16)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// NewRequestID devuelve un identificador corto para correlacionar logs.
func NewRequestID() string {
	return "req-" + hex.EncodeToString(randomBytes(6))
}
