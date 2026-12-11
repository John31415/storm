package ids

import (
	"regexp"
	"testing"
)

var uuidV4 = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func TestUUIDFormatAndUniqueness(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 1000; i++ {
		id := NewUUID()
		if !uuidV4.MatchString(id) {
			t.Fatalf("UUID inválido: %q", id)
		}
		if seen[id] {
			t.Fatalf("UUID repetido: %q", id)
		}
		seen[id] = true
	}
}

func TestRequestIDFormat(t *testing.T) {
	if ok, _ := regexp.MatchString(`^req-[0-9a-f]{12}$`, NewRequestID()); !ok {
		t.Fatal("formato de request id inesperado")
	}
}
