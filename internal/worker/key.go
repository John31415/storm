package worker

import (
	"regexp"
	"strings"
)

var keyRe = regexp.MustCompile(`^[a-z0-9._-]+(/[a-z0-9._-]+)*$`)

// ValidKey aplica PROTOCOLO §6: segmentos [a-z0-9._-] separados por «/», sin «..».
func ValidKey(key string) bool {
	if !keyRe.MatchString(key) {
		return false
	}
	for _, seg := range strings.Split(key, "/") {
		if seg == ".." || seg == "." {
			return false
		}
	}
	return true
}
