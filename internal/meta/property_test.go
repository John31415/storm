package meta_test

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/John31415/storm/internal/meta"
)

// genOps produce una secuencia aleatoria (determinista por semilla) de comandos.
// Mezcla pasos «lógicos» (avanzar el ciclo de vida de un job: crear, asignar,
// empezar, confirmar o fallar, a veces reasignar) con ruido (comandos al azar,
// válidos e inválidos), para llegar a estados profundos y a la vez chocar con ellos.
func genOps(seed int64, n int) []any {
	r := rand.New(rand.NewSource(seed))
	jobs := []string{"j1", "j2", "j3", "j4", "j5", "j6"}
	pick := func(xs ...string) string { return xs[r.Intn(len(xs))] }
	type plan struct {
		created, started, done bool
		attempt                int
		ds, algo               string
		worker                 string // quién tiene el attempt actual
		inc                    int    // y con qué incarnation
	}
	workers := []string{"w1", "w2", "w3"}
	incOf := map[string]int{} // incarnation vigente de cada worker (la predice el generador)
	nonce := 0
	var regs []meta.Register // registros ya emitidos: se reenvían como duplicados
	plans := map[string]*plan{}
	for _, j := range jobs {
		plans[j] = &plan{ds: pick("d1", "d2"), algo: pick("linear_regression", "mlp")}
	}
	at := T0
	register := func(w string) meta.Register {
		nonce++
		incOf[w]++
		c := meta.Register{NodeID: w, Addr: w + ":7003", CPUs: 2, Slots: 1, Nonce: fmt.Sprintf("%s-%d", w, nonce), At: at}
		regs = append(regs, c)
		return c
	}
	ops := []any{
		meta.CreateDataset{ID: "d1", Name: "n1", Path: "p", Format: "csv", SizeBytes: 1, At: at},
		meta.CreateDataset{ID: "d2", Name: "n2", Path: "p", Format: "csv", SizeBytes: 1, At: at},
		register("w1"), register("w2"), register("w3"),
	}
	artOf := func(k string) meta.Artifact {
		return meta.Artifact{Key: k, Checksum: "sha256:" + k, Size: 1, Replicas: []string{"n1", "n2", "n3"}}
	}
	for len(ops) < n {
		at = at.Add(time.Second)
		j := pick(jobs...)
		p := plans[j]
		if r.Intn(100) < 60 { // paso lógico
			switch {
			case !p.created:
				p.created = true
				ops = append(ops, meta.CreateJob{ID: j, DatasetID: p.ds, Algorithm: p.algo, Params: map[string]any{"e": 1.0}, At: at})
			case p.attempt == 0 || (!p.done && r.Intn(8) == 0): // asignar o reasignar
				w := pick(workers...)
				ops = append(ops, meta.Assign{JobID: j, Worker: w, WorkerIncarnation: incOf[w], FromAttempt: p.attempt, At: at})
				p.attempt++
				p.worker, p.inc = w, incOf[w]
			case !p.started:
				p.started = true
				ops = append(ops, meta.Started{JobID: j, Attempt: p.attempt, NodeID: p.worker, Incarnation: p.inc, At: at})
			case !p.done && r.Intn(5) > 0:
				p.done = true
				ops = append(ops, meta.Commit{JobID: j, Attempt: p.attempt, NodeID: p.worker, Incarnation: p.inc, Artifact: artOf("k-" + j), Metrics: map[string]any{"r2": 0.5}, At: at})
			case !p.done:
				p.done = true
				ops = append(ops, meta.Fail{JobID: j, Attempt: p.attempt, NodeID: p.worker, Incarnation: p.inc, ErrorCode: "training_error", Error: "e", At: at})
			default: // job ya terminado: reintento del último paso (duplicado) o activación
				if r.Intn(2) == 0 {
					ops = append(ops, meta.SetActive{ModelID: meta.ModelIDFor(j)})
				} else {
					ops = append(ops, meta.Commit{JobID: j, Attempt: p.attempt, NodeID: p.worker, Incarnation: p.inc, Artifact: artOf("k-" + j), At: at})
				}
			}
			continue
		}
		att := r.Intn(5) // ruido
		switch r.Intn(13) {
		case 0:
			ops = append(ops, meta.CreateDataset{ID: pick("d1", "d2", "d3"), Name: pick("n1", "n2"), Path: pick("p", "q"), Format: "csv", SizeBytes: 1, At: at})
		case 1:
			ops = append(ops, meta.CreateJob{ID: j, DatasetID: pick("d1", "d2", "nope"), Algorithm: pick("linear_regression", "mlp"), Params: map[string]any{"e": float64(r.Intn(2))}, At: at})
		case 2:
			w := pick("w1", "w2", "w9")
			ops = append(ops, meta.Assign{JobID: j, Worker: w, WorkerIncarnation: 1 + r.Intn(2)*incOf[w], FromAttempt: att, At: at})
		case 3:
			ops = append(ops, meta.Started{JobID: j, Attempt: att, NodeID: pick(workers...), Incarnation: 1 + r.Intn(2), At: at})
		case 4, 5:
			k := pick("k1", "k2", "k-"+j)
			ck := "sha256:" + k
			if r.Intn(5) == 0 {
				ck = "sha256:otro"
			}
			ops = append(ops, meta.Commit{JobID: j, Attempt: att, NodeID: pick(workers...), Incarnation: 1 + r.Intn(2), Artifact: meta.Artifact{Key: k, Checksum: ck, Size: 1, Replicas: []string{"n1"}}, Metrics: map[string]any{"r2": float64(r.Intn(3))}, At: at})
		case 6:
			ops = append(ops, meta.Fail{JobID: j, Attempt: att, NodeID: pick(workers...), Incarnation: 1 + r.Intn(2), ErrorCode: pick("training_error", "worker_lost", "inventado"), Error: "e", At: at})
		case 7:
			ops = append(ops, meta.SetActive{ModelID: meta.ModelIDFor(j)})
		case 8:
			ops = append(ops, meta.SetActive{ModelID: "no-existe"})
		case 9: // expiración (a veces falsa); el generador no sabe si el worker sigue vivo
			if r.Intn(3) == 0 {
				w := pick(workers...)
				ops = append(ops, meta.ExpireWorker{NodeID: w, Incarnation: incOf[w], At: at})
			}
		case 10: // re-registro
			if r.Intn(2) == 0 {
				ops = append(ops, register(pick(workers...)))
			}
		case 11: // retiro (solo prospera si está muerto)
			w := pick(workers...)
			ops = append(ops, meta.RetireWorker{NodeID: w, Incarnation: incOf[w]})
		case 12: // register duplicado (idempotente o tardío) o inválido; ninguno cambia el contador
			if r.Intn(2) == 0 {
				ops = append(ops, regs[r.Intn(len(regs))])
			} else {
				ops = append(ops, meta.Register{NodeID: pick("", "w1"), Addr: "x", CPUs: 0, Slots: 1, Nonce: pick("", "dup"), At: at})
			}
		}
	}
	return ops
}

func applyAll(t *testing.T, s *meta.State, ops []any) {
	t.Helper()
	for i, op := range ops {
		data, _ := meta.Encode(op)
		s.Apply(uint64(i+1), data)
	}
}

// Propiedades sobre secuencias aleatorias de comandos:
//
//	P1 los invariantes de STORM se cumplen tras CADA comando (aceptado o rechazado);
//	P2 un job terminado no cambia nunca;
//	P3 aplicar un comando dos veces seguidas equivale a aplicarlo una (duplicado sin efecto);
//	P4 determinismo: cinco réplicas que aplican la misma secuencia acaban idénticas;
//	P5 un comando rechazado no cambia el estado.
func TestStateMachineProperties(t *testing.T) {
	accepted, rejected, succeeded, failedJobs := 0, 0, 0, 0
	nSeeds, minSucceeded, minAccepted := int64(30), 100, 2000
	if testing.Short() {
		nSeeds, minSucceeded, minAccepted = 8, 25, 500
	}
	for seed := int64(1); seed <= nSeeds; seed++ {
		ops := genOps(seed, 250)
		s := meta.NewState()
		for i, op := range ops {
			terminal := map[string]string{}
			for _, j := range s.Jobs() {
				if j.Status == meta.StatusSucceeded || j.Status == meta.StatusFailed {
					b, _ := jsonOf(j)
					terminal[j.ID] = b
				}
			}
			before := s.Dump()
			data, _ := meta.Encode(op)
			r := s.Apply(uint64(i+1), data).(meta.Result)
			if err := s.CheckInvariants(); err != nil {
				t.Fatalf("[seed %d, op %d %T] P1: %v", seed, i, op, err)
			}
			for _, j := range s.Jobs() {
				if want, ok := terminal[j.ID]; ok {
					if got, _ := jsonOf(j); got != want {
						t.Fatalf("[seed %d, op %d] P2: el job terminado %s cambió", seed, i, j.ID)
					}
				}
			}
			after := s.Dump()
			if r.Err != nil {
				rejected++
				if !bytes.Equal(before, after) {
					t.Fatalf("[seed %d, op %d %T] P5: un comando rechazado (%v) cambió el estado", seed, i, op, r.Err)
				}
			} else {
				accepted++
			}
			r2 := s.Apply(uint64(i+1), data).(meta.Result) // duplicado inmediato
			if !bytes.Equal(after, s.Dump()) {
				t.Fatalf("[seed %d, op %d %T] P3: aplicar dos veces cambió el estado (1ª: %+v, 2ª: %+v)", seed, i, op, r.Err, r2.Err)
			}
		}
		for _, j := range s.Jobs() {
			switch j.Status {
			case meta.StatusSucceeded:
				succeeded++
			case meta.StatusFailed:
				failedJobs++
			}
		}
		ref := s.Dump()
		for k := 0; k < 4; k++ {
			o := meta.NewState()
			applyAll(t, o, ops)
			if !bytes.Equal(ref, o.Dump()) {
				t.Fatalf("[seed %d] P4: réplica %d diverge", seed, k)
			}
		}
	}
	t.Logf("comandos aceptados=%d, rechazados=%d; jobs que llegaron a SUCCEEDED=%d, a FAILED=%d", accepted, rejected, succeeded, failedJobs)
	if succeeded < minSucceeded || failedJobs < 5 || accepted < minAccepted || rejected < 300 {
		t.Fatalf("el generador no llega a estados profundos: aceptados=%d rechazados=%d SUCCEEDED=%d FAILED=%d", accepted, rejected, succeeded, failedJobs)
	}
}

func jsonOf(v any) (string, error) {
	b, err := jsonMarshal(v)
	return string(b), err
}

func TestModelIDForIsAStableUUID(t *testing.T) {
	a, b := meta.ModelIDFor("j"), meta.ModelIDFor("j")
	if a != b || a == meta.ModelIDFor("k") || len(a) != 36 || a[14] != '5' {
		t.Fatalf("ModelIDFor: %q %q", a, b)
	}
}
