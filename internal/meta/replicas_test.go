package meta_test

import (
	"testing"
	"time"

	"github.com/John31415/storm/internal/meta"
)

func artWith(key string, reps ...string) meta.Artifact {
	return meta.Artifact{Key: key, Checksum: "sha256:" + key, Size: 10, Replicas: reps}
}

// I4: un modelo implica un artefacto con >= min_replicas réplicas DISTINTAS registradas.
func TestCommitRequiresMinReplicasI4(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	e.run("j", "w1")
	for _, reps := range [][]string{{"n1", "n2"}, {"n1", "n1", "n2"}, {"", "n1", "n2"}, nil} {
		e.rejects(meta.CodeInsufficientReplicas, meta.Commit{JobID: "j", Attempt: 1, Artifact: artWith("models/j/1/m", reps...), MinReplicas: 3, At: T0})
	}
	if got := e.s.Models(""); len(got) != 0 {
		t.Fatalf("un commit rechazado no puede dejar modelo: %+v", got)
	}
	if j := e.job("j"); j.Status != meta.StatusRunning || j.ModelID != nil {
		t.Fatalf("el job debía seguir RUNNING: %+v", j)
	}
	r := e.ok(meta.Commit{JobID: "j", Attempt: 1, Artifact: artWith("models/j/1/m", "n1", "n2", "n1", "n3"), MinReplicas: 3, At: T0})
	m, _ := e.s.Model(*r.Job.ModelID)
	if len(m.Artifact.Replicas) != 3 || m.Artifact.Replicas[0] != "n1" || m.Artifact.Replicas[2] != "n3" {
		t.Fatalf("las réplicas deben quedar sin repetir y en orden: %v", m.Artifact.Replicas)
	}
	if err := e.s.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

// MinReplicas = 0 conserva el comportamiento anterior (tests y herramientas).
func TestCommitWithoutMinReplicasStillAcceptsOne(t *testing.T) {
	e := newEnv(t)
	e.submit("j")
	e.run("j", "w1")
	e.ok(meta.Commit{JobID: "j", Attempt: 1, Artifact: artWith("models/j/1/m", "n1"), At: T0})
}

func commitJ(e *env) string {
	e.submit("j")
	e.run("j", "w1")
	r := e.ok(meta.Commit{JobID: "j", Attempt: 1, Artifact: artWith("models/j/1/m", "n1", "n2", "n3"), MinReplicas: 3, At: T0})
	return *r.Job.ModelID
}

// I5: set_replicas es compare-and-set e idempotente.
func TestSetReplicasIsCompareAndSetI5(t *testing.T) {
	e := newEnv(t)
	mid := commitJ(e)
	cmd := meta.SetReplicas{Kind: "model", ID: mid, Expect: []string{"n1", "n2", "n3"}, Replicas: []string{"n1", "n3", "n4"}}
	if r := e.ok(cmd); r.Existing {
		t.Fatal("la primera aplicación no es un duplicado")
	}
	m, _ := e.s.Model(mid)
	if got := m.Artifact.Replicas; len(got) != 3 || got[1] != "n3" || got[2] != "n4" {
		t.Fatalf("réplicas tras set_replicas: %v", got)
	}
	if r := e.ok(cmd); !r.Existing { // reintento tras resultado desconocido
		t.Fatal("repetir el mismo comando debe ser éxito idempotente")
	}
	e.rejects(meta.CodeReplicasConflict, meta.SetReplicas{Kind: "model", ID: mid, Expect: []string{"n1", "n2", "n3"}, Replicas: []string{"n1", "n2", "n5"}})
	e.rejects(meta.CodeInvalidCommand, meta.SetReplicas{Kind: "model", ID: mid, Expect: []string{"n1", "n3", "n4"}, Replicas: nil})
	e.rejects(meta.CodeInvalidCommand, meta.SetReplicas{Kind: "model", ID: mid, Expect: []string{"n1", "n3", "n4"}, Replicas: []string{"n1", "n1"}})
	e.rejects(meta.CodeInvalidCommand, meta.SetReplicas{Kind: "otro", ID: mid, Expect: []string{"n1"}, Replicas: []string{"n2"}})
	e.rejects(meta.CodeModelNotFound, meta.SetReplicas{Kind: "model", ID: "nope", Expect: []string{"n1"}, Replicas: []string{"n2"}})
	e.rejects(meta.CodeDatasetNotFound, meta.SetReplicas{Kind: "dataset", ID: "nope", Expect: []string{"n1"}, Replicas: []string{"n2"}})
	if err := e.s.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

// set_replicas no toca el job, el puntero activo ni las versiones.
func TestSetReplicasDoesNotTouchJobsOrActivePointer(t *testing.T) {
	e := newEnv(t)
	mid := commitJ(e)
	before := string(e.s.Dump())
	e.ok(meta.SetReplicas{Kind: "model", ID: mid, Expect: []string{"n1", "n2", "n3"}, Replicas: []string{"n3", "n4", "n5"}})
	j := e.job("j")
	m, _ := e.s.Model(mid)
	if j.Status != meta.StatusSucceeded || !m.IsActive || m.Version != 1 {
		t.Fatalf("estado alterado: job=%+v modelo=%+v", j, m)
	}
	if before == string(e.s.Dump()) {
		t.Fatal("el estado debía cambiar (las réplicas)")
	}
}

func TestDatasetReplicas(t *testing.T) {
	e := newEnv(t)
	base := meta.CreateDataset{ID: "d-2", Name: "digits", Path: "digits/train.csv", Format: "csv", SizeBytes: 5,
		Checksum: "sha256:aa", BlobKey: "datasets/d-2/data", At: T0}
	short := base
	short.Replicas, short.MinReplicas = []string{"n1", "n2"}, 3
	e.rejects(meta.CodeInsufficientReplicas, short)
	if _, ok := e.s.Dataset("d-2"); ok {
		t.Fatal("un dataset rechazado no puede existir")
	}
	full := base
	full.Replicas, full.MinReplicas = []string{"n1", "n2", "n3"}, 3
	e.ok(full)
	d, _ := e.s.Dataset("d-2")
	d.Replicas[0] = "zz" // la copia devuelta no debe aliasar el estado
	if again, _ := e.s.Dataset("d-2"); again.Replicas[0] != "n1" {
		t.Fatal("Dataset() devolvió un slice compartido con el estado")
	}
	e.ok(meta.SetReplicas{Kind: "dataset", ID: "d-2", Expect: []string{"n1", "n2", "n3"}, Replicas: []string{"n1", "n2", "n4"}})
	if r := e.ok(full); !r.Existing { // reintentar el POST original tras una reparación sigue siendo idempotente
		t.Fatal("create_dataset idempotente no debe comparar las réplicas")
	}
	// por ruta (sin blob): no se exigen réplicas, es el camino provisional
	e.ok(meta.CreateDataset{ID: "d-3", Name: "legacy", Path: "a.csv", Format: "csv", MinReplicas: 3, At: T0})
	if err := e.s.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

func TestMinReplicasSetting(t *testing.T) {
	if meta.DefaultWorkerSettings().MinReplicas != 0 {
		t.Fatal("DefaultWorkerSettings (tests) no impone réplicas")
	}
	s, err := meta.LoadWorkerSettings(env1(nil))
	if err != nil || s.MinReplicas != 3 {
		t.Fatalf("el valor de producción es 3: %+v %v", s, err)
	}
	s, err = meta.LoadWorkerSettings(env1(map[string]string{"STORM_META_MIN_REPLICAS": "2"}))
	if err != nil || s.MinReplicas != 2 {
		t.Fatalf("%+v %v", s, err)
	}
}

func TestHTTPCommitAndDatasetValidateReplicas(t *testing.T) {
	h := newWH(t, func(s *meta.WorkerSettings) { s.MinReplicas = 2 }) // Addrs de la harness: n1 y n3
	inc := h.register("n1", "a")
	h.job("j1")
	h.assign("j1", "n1", inc, 0)
	base := func(reps []string) map[string]any {
		return map[string]any{"node_id": "n1", "incarnation": inc, "attempt": 1,
			"finished_at": T0.Add(40 * time.Second).Format(time.RFC3339Nano),
			"artifact":    map[string]any{"key": "models/j1/1/m", "checksum": "sha256:abc", "size": 1, "replicas": reps},
			"metrics":     map[string]any{"r2": 0.5}}
	}
	h.want(h.w("POST", "/v1/jobs/j1/started", map[string]any{"node_id": "n1", "incarnation": inc, "attempt": 1,
		"started_at": T0.Add(5 * time.Second).Format(time.RFC3339Nano)}), 200, "")
	h.want(h.w("POST", "/v1/jobs/j1/commit", base([]string{"n1"})), 422, "insufficient_replicas")
	h.want(h.w("POST", "/v1/jobs/j1/commit", base([]string{"n1", "n1"})), 422, "insufficient_replicas")
	h.want(h.w("POST", "/v1/jobs/j1/commit", base([]string{"n1", "n9"})), 422, "validation_error")
	h.want(h.w("POST", "/v1/jobs/j1/commit", base([]string{"n1", "n3"})), 200, "")

	dsBlob := func(reps []string) map[string]any {
		return map[string]any{"id": "d-9", "name": "con-blob", "path": "x.csv", "format": "csv", "size_bytes": 3,
			"checksum": "sha256:aa", "blob_key": "datasets/d-9/data", "replicas": reps}
	}
	h.want(h.c("POST", "/v1/datasets", dsBlob([]string{"n1"})), 422, "insufficient_replicas")
	h.want(h.c("POST", "/v1/datasets", dsBlob([]string{"n1", "n3"})), 201, "")
}
