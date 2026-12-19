package meta

import (
	"strconv"
)

// distinctIDs devuelve los ids no vacíos sin repetir, conservando el orden. Es una función
// pura: Apply la usa para contar réplicas de forma idéntica en todas las réplicas de meta.
func distinctIDs(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, id := range in {
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, id)
	}
	return out
}

func sameList(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func cloneDataset(d *Dataset) Dataset {
	c := *d
	c.Replicas = append([]string(nil), d.Replicas...)
	if len(c.Replicas) == 0 {
		c.Replicas = nil
	}
	return c
}

// setReplicas implementa el comando SetReplicas (compare-and-set sobre el conjunto).
func (s *State) setReplicas(c SetReplicas) Result {
	want := distinctIDs(c.Replicas)
	if len(want) == 0 || len(want) != len(c.Replicas) {
		return fail(CodeInvalidCommand, "set_replicas: replicas vacías, repetidas o con ids vacíos")
	}
	var cur *[]string
	switch c.Kind {
	case "model":
		m := s.models[c.ID]
		if m == nil {
			return fail(CodeModelNotFound, "modelo %s", c.ID)
		}
		cur = &m.Artifact.Replicas
	case "dataset":
		d := s.datasets[c.ID]
		if d == nil {
			return fail(CodeDatasetNotFound, "dataset %s", c.ID)
		}
		cur = &d.Replicas
	default:
		return fail(CodeInvalidCommand, "set_replicas: kind %q desconocido", c.Kind)
	}
	existing := sameList(*cur, want)
	if !existing {
		if !sameList(*cur, c.Expect) {
			return fail(CodeReplicasConflict, "el conjunto actual es %v y se esperaba %v", *cur, c.Expect)
		}
		*cur = want
	}
	if c.Kind == "model" {
		return Result{Model: s.view(s.models[c.ID]), Existing: existing}
	}
	cp := cloneDataset(s.datasets[c.ID])
	return Result{Dataset: &cp, Existing: existing}
}

// replicasProblem valida en el borde HTTP (no replicado) las réplicas que declara un cliente:
// ids no vacíos y, si MinReplicas > 0, conocidos (los 5 nodos) y suficientes. Devuelve un
// código y un texto, o "" si todo está bien. Apply repite solo el RECUENTO (determinista).
func (s *Server) replicasProblem(reps []string, required bool) (code, msg string) {
	seen := make(map[string]bool, len(reps))
	for _, r := range reps {
		if r == "" || len(r) > 256 {
			return "validation_error", "réplica con id vacío o demasiado largo"
		}
		if s.Settings.MinReplicas > 0 && len(s.Addrs) > 0 {
			if _, ok := s.Addrs[r]; !ok {
				return "validation_error", "réplica desconocida: " + r
			}
		}
		seen[r] = true
	}
	if required && s.Settings.MinReplicas > 0 && len(seen) < s.Settings.MinReplicas {
		return CodeInsufficientReplicas, "se exigen al menos " + strconv.Itoa(s.Settings.MinReplicas) +
			" réplicas distintas y llegaron " + strconv.Itoa(len(seen))
	}
	return "", ""
}
