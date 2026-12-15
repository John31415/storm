package meta_test

import (
	"testing"
	"time"

	"github.com/John31415/storm/internal/meta"
)

// test_same_job_cannot_create_two_models: un job solo produce un modelo, aunque se
// repita el Commit con otro artefacto o con otro attempt tras SUCCEEDED.
func TestOneModelPerJobEvenIfCommitRepeats(t *testing.T) {
	e := newEnv(t)
	e.submit("a")
	e.finish("a", "ka", 0)
	// Repetir el mismo commit es idempotente; con otro artefacto se rechaza (ya cubierto);
	// lo que se comprueba aquí es el efecto: sigue habiendo UN solo modelo.
	e.do(meta.Commit{JobID: "a", Attempt: e.job("a").Attempt, Artifact: art("ka"),
		Metrics: map[string]any{"r2": 0.0}, At: T0})
	e.do(meta.Commit{JobID: "a", Attempt: e.job("a").Attempt, Artifact: art("otro"),
		Metrics: map[string]any{"r2": 0.0}, At: T0})
	if n := len(e.s.Models("")); n != 1 {
		t.Fatalf("un job no puede tener %d modelos", n)
	}
}

// test_set_active_wrong_name: la activación opera sobre el modelo por id y no puede
// dejar dos activos en un mismo nombre ni desactivar otro nombre.
func TestSetActiveDoesNotTouchOtherNames(t *testing.T) {
	e := newEnv(t)
	e.ok(meta.CreateDataset{ID: "d-2", Name: "otro", Path: "o.csv", Format: "csv", At: T0})
	e.submit("a")
	e.ok(meta.CreateJob{ID: "b", DatasetID: "d-2", Algorithm: "linear_regression", At: T0})
	ma := *e.finish("a", "ka", 0).Job.ModelID
	mb := *e.finish("b", "kb", 0).Job.ModelID
	e.ok(meta.SetActive{ModelID: ma})
	if m, _ := e.s.Model(mb); !m.IsActive {
		t.Fatal("activar un modelo de un nombre no debe desactivar el de otro nombre")
	}
}

// test_list_is_ordered_by_creation
func TestJobsAreListedInCreationOrder(t *testing.T) {
	e := newEnv(t)
	for i, id := range []string{"j3", "j1", "j2"} {
		e.ok(meta.CreateJob{ID: id, DatasetID: "d-1", Algorithm: "linear_regression",
			At: T0.Add(time.Duration(i) * time.Second)})
	}
	got := []string{}
	for _, j := range e.s.Jobs() {
		got = append(got, j.ID)
	}
	want := []string{"j3", "j1", "j2"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("orden %v, esperado %v", got, want)
		}
	}
}

// test_update_unknown_job_returns_false: CAS sobre un job inexistente no tiene efecto.
func TestCommandsOnUnknownJobAreRejectedWithoutEffect(t *testing.T) {
	e := newEnv(t)
	before := string(e.s.Dump())
	for _, cmd := range []any{
		meta.Started{JobID: "x", Attempt: 1, At: T0},
		meta.Commit{JobID: "x", Attempt: 1, Artifact: art("k"), At: T0},
		meta.Fail{JobID: "x", Attempt: 1, ErrorCode: "training_error", At: T0},
		meta.Assign{JobID: "x", Worker: "w1", FromAttempt: 0, At: T0},
	} {
		if r := e.do(cmd); r.Err == nil {
			t.Fatalf("%T sobre job inexistente debía rechazarse", cmd)
		}
	}
	if string(e.s.Dump()) != before {
		t.Fatal("un comando rechazado no debe cambiar el estado")
	}
}
