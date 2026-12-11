package httpx

import (
	"encoding/json"
	"fmt"
	"net/http"
)

// MaxBodyBytes limita los cuerpos JSON de control (no los blobs).
const MaxBodyBytes = 1 << 20

// ErrorBody es el formato de error del contrato: {"error","detail"}.
type ErrorBody struct {
	Error  string `json:"error"`
	Detail string `json:"detail"`
}

func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func WriteError(w http.ResponseWriter, status int, code, detail string) {
	WriteJSON(w, status, ErrorBody{Error: code, Detail: detail})
}

// DecodeJSON lee un cuerpo JSON acotado en tamaño.
func DecodeJSON(w http.ResponseWriter, r *http.Request, v any) error {
	r.Body = http.MaxBytesReader(w, r.Body, MaxBodyBytes)
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		return fmt.Errorf("cuerpo JSON inválido: %w", err)
	}
	return nil
}
