package meta_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/John31415/storm/internal/clock"
	"github.com/John31415/storm/internal/httpx"
	"github.com/John31415/storm/internal/meta"
	"github.com/John31415/storm/internal/store"
)

const ck = "sha256:x"

var five = []string{"n1", "n2", "n3", "n4", "n5"}

func upWith(keys ...string) meta.StoreObs {
	m := map[string]meta.InvEntry{}
	for _, k := range keys {
		m[k] = meta.InvEntry{Key: k, Checksum: ck, AgeMS: 100_000}
	}
	return meta.StoreObs{Reachable: true, Blobs: m}
}

func down(d time.Duration) meta.StoreObs { return meta.StoreObs{Reachable: false, DownFor: d} }

func setOf(l []string) string {
	s := append([]string(nil), l...)
	sort.Strings(s)
	return strings.Join(s, ",")
}

const key = "models/j/1/m"

var ref = meta.BlobRef{Kind: "model", ID: "m1", Key: key, Checksum: ck, Replicas: []string{"n1", "n2", "n3"}}

func TestPlanRepairTable(t *testing.T) {
	grace := 5 * time.Second
	cases := []struct {
		name        string
		obs         map[string]meta.StoreObs
		wantAction  bool
		wantTargets string // conjunto exacto si no vacío
		wantUnder   int
		wantLost    int
	}{
		{"sano: 3 confirmadas", map[string]meta.StoreObs{"n1": upWith(key), "n2": upWith(key), "n3": upWith(key), "n4": upWith(), "n5": upWith()}, false, "", 0, 0},
		{"una réplica registrada responde y no tiene el blob", map[string]meta.StoreObs{"n1": upWith(key), "n2": upWith(key), "n3": upWith(), "n4": upWith(), "n5": upWith()}, true, "", 1, 0},
		{"inalcanzable bajo la gracia: se espera", map[string]meta.StoreObs{"n1": upWith(key), "n2": upWith(key), "n3": down(2 * time.Second), "n4": upWith(), "n5": upWith()}, false, "", 1, 0},
		{"inalcanzable en la gracia: se repara", map[string]meta.StoreObs{"n1": upWith(key), "n2": upWith(key), "n3": down(grace), "n4": upWith(), "n5": upWith()}, true, "", 1, 0},
		{"doble fallo: solo caben n4 y n5", map[string]meta.StoreObs{"n1": upWith(key), "n2": down(grace), "n3": down(10 * time.Second), "n4": upWith(), "n5": upWith()}, true, "n4,n5", 1, 0},
		{"sin ninguna copia y todas perdidas: alarma", map[string]meta.StoreObs{"n1": upWith(), "n2": down(grace), "n3": down(grace), "n4": upWith(), "n5": upWith()}, false, "", 1, 1},
		{"sin copias pero con un dudoso: esperar, sin alarma", map[string]meta.StoreObs{"n1": upWith(), "n2": down(time.Second), "n3": upWith(), "n4": upWith(), "n5": upWith()}, false, "", 1, 0},
		{"sin destinos alcanzables", map[string]meta.StoreObs{"n1": upWith(key), "n2": down(grace), "n3": down(grace), "n4": down(grace), "n5": down(grace)}, false, "", 1, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := meta.PlanRepair([]meta.BlobRef{ref}, c.obs, 3, grace)
			if (len(p.Actions) == 1) != c.wantAction || p.UnderReplicated != c.wantUnder || len(p.Lost) != c.wantLost {
				t.Fatalf("plan: acciones=%d under=%d lost=%d, quería acción=%v under=%d lost=%d", len(p.Actions), p.UnderReplicated, len(p.Lost), c.wantAction, c.wantUnder, c.wantLost)
			}
			if c.wantAction && c.wantTargets != "" && setOf(p.Actions[0].Targets) != c.wantTargets {
				t.Fatalf("destinos %v, quería %s", p.Actions[0].Targets, c.wantTargets)
			}
		})
	}
	// checksum distinto en una réplica registrada = perdida
	obs := map[string]meta.StoreObs{"n1": upWith(key), "n2": upWith(key), "n3": upWith(), "n4": upWith(), "n5": upWith()}
	obs["n3"] = meta.StoreObs{Reachable: true, Blobs: map[string]meta.InvEntry{key: {Key: key, Checksum: "sha256:otro"}}}
	if p := meta.PlanRepair([]meta.BlobRef{ref}, obs, 3, grace); len(p.Actions) != 1 {
		t.Fatalf("un contenido distinto no cuenta como réplica: %+v", p)
	}
}

func TestNextReplicas(t *testing.T) {
	a := meta.RepairAction{Confirmed: []string{"n1"}, Retain: []string{"n2", "n3"}}
	cases := []struct {
		copied []string
		want   string
	}{
		{[]string{"n4", "n5"}, "n1,n4,n5"},       // llega a 3: los inalcanzables se sueltan
		{[]string{"n4"}, "n1,n4,n2"},             // no llega: se conserva el primer inalcanzable
		{nil, "n1,n2,n3"},                        // nada copiado: se conservan hasta rf
		{[]string{"n1", "n4", "n5"}, "n1,n4,n5"}, // duplicados no cuentan
	}
	for _, c := range cases {
		if got := strings.Join(a.NextReplicas(c.copied, 3), ","); got != c.want {
			t.Errorf("copied=%v: got %s, want %s", c.copied, got, c.want)
		}
	}
}

// I6/I7 (planificador): sobre observaciones aleatorias, nunca copia a donde no debe, nunca pierde
// una réplica confirmada y nunca actúa si ya hay rf confirmadas.
func TestPlanRepairProperties(t *testing.T) {
	for seed := int64(1); seed <= 400; seed++ {
		r := rand.New(rand.NewSource(seed))
		obs := map[string]meta.StoreObs{}
		for _, n := range five {
			switch r.Intn(4) {
			case 0:
				obs[n] = down(time.Duration(r.Intn(10)) * time.Second)
			case 1:
				obs[n] = upWith()
			default:
				obs[n] = upWith(key)
			}
		}
		perm := r.Perm(5)
		reps := []string{five[perm[0]], five[perm[1]], five[perm[2]]}[:1+r.Intn(3)]
		rf := 3
		p := meta.PlanRepair([]meta.BlobRef{{Kind: "model", ID: "m", Key: key, Checksum: ck, Replicas: reps}}, obs, rf, 5*time.Second)
		for _, a := range p.Actions {
			if len(a.Confirmed) >= rf || len(a.Confirmed) == 0 || !contains(a.Confirmed, a.Source) {
				t.Fatalf("seed %d: acción inválida %+v", seed, a)
			}
			if len(a.Targets) == 0 || len(a.Targets) > rf-len(a.Confirmed) {
				t.Fatalf("seed %d: destinos fuera de rango %+v", seed, a)
			}
			seen := map[string]bool{}
			for _, tg := range a.Targets {
				if !obs[tg].Reachable || contains(a.Confirmed, tg) || seen[tg] {
					t.Fatalf("seed %d: destino ilegal %s en %+v", seed, tg, a)
				}
				seen[tg] = true
			}
			next := a.NextReplicas(a.Targets, rf)
			distinct := map[string]bool{}
			for _, n := range next {
				distinct[n] = true
			}
			if len(next) > rf || len(distinct) != len(next) {
				t.Fatalf("seed %d: conjunto final inválido %v", seed, next)
			}
			for _, c := range a.Confirmed {
				if !contains(next, c) {
					t.Fatalf("seed %d: se perdió la confirmada %s: %v", seed, c, next)
				}
			}
		}
	}
}

func contains(l []string, s string) bool {
	for _, x := range l {
		if x == s {
			return true
		}
	}
	return false
}

func entry(k, sum string, ageMS int64) meta.InvEntry {
	return meta.InvEntry{Key: k, Checksum: sum, AgeMS: ageMS}
}

func TestPlanOrphansTable(t *testing.T) {
	jobs := map[string]meta.Job{
		"run":  {ID: "run", Status: meta.StatusRunning, Attempt: 2},
		"done": {ID: "done", Status: meta.StatusSucceeded, Attempt: 1},
		"bad":  {ID: "bad", Status: meta.StatusFailed, Attempt: 1},
	}
	registered := map[string]meta.BlobRef{
		"models/done/1/m":  {Kind: "model", ID: "m", Key: "models/done/1/m", Checksum: ck, Replicas: []string{"n1"}},
		"datasets/d1/data": {Kind: "dataset", ID: "d1", Key: "datasets/d1/data", Checksum: ck, Replicas: []string{"n1"}},
	}
	big, small := int64(100_000), int64(5_000)
	n1 := map[string]meta.InvEntry{
		"models/done/1/m":      entry("models/done/1/m", ck, big),    // registrado y en el conjunto: se conserva
		"models/dead/1/m":      entry("models/dead/1/m", ck, big),    // job desconocido
		"models/young/1/m":     entry("models/young/1/m", ck, small), // joven: en vuelo
		"models/run/2/m":       entry("models/run/2/m", ck, big),     // attempt vigente: se conserva
		"models/run/1/m":       entry("models/run/1/m", ck, big),     // attempt viejo
		"models/bad/1/m":       entry("models/bad/1/m", ck, big),     // job terminal
		"datasets/d1/data":     entry("datasets/d1/data", ck, big),
		"datasets/d1/otro":     entry("datasets/d1/otro", ck, big),           // dataset reemplazado
		"datasets/d9/data":     entry("datasets/d9/data", ck, 3_600_000),     // sin registrar y viejo
		"datasets/d8/data":     entry("datasets/d8/data", ck, 60_000),        // sin registrar y joven
		"datasets/legacy/data": entry("datasets/legacy/data", ck, 3_600_000), // dataset por ruta
		"weird/x":              entry("weird/x", ck, big),
		"models/run/x/m":       entry("models/run/x/m", ck, big),
	}
	n2 := map[string]meta.InvEntry{
		"models/done/1/m":  entry("models/done/1/m", ck, big),             // registrado pero n2 no es réplica: excedente
		"datasets/d1/data": entry("datasets/d1/data", "sha256:otro", big), // contenido distinto del registrado
	}
	p := meta.PlanOrphans(meta.OrphanInput{
		Obs:        map[string]meta.StoreObs{"n1": {Reachable: true, Blobs: n1}, "n2": {Reachable: true, Blobs: n2}, "n3": down(time.Hour)},
		Registered: registered, Jobs: jobs,
		DatasetKey: map[string]string{"d1": "datasets/d1/data", "legacy": ""},
		ModelGrace: 30 * time.Second, DatasetGrace: 10 * time.Minute,
	})
	got := map[string]string{}
	for _, d := range p.Deletes {
		got[d.Node+" "+d.Key] = d.Reason
	}
	want := map[string]string{
		"n1 models/dead/1/m": "job_unknown", "n1 models/run/1/m": "stale_attempt", "n1 models/bad/1/m": "job_terminal",
		"n1 datasets/d1/otro": "dataset_superseded", "n1 datasets/d9/data": "dataset_unregistered",
		"n2 datasets/d1/data": "wrong_content",
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("borrados:\n got  %v\n want %v", got, want)
	}
	if p.Surplus != 1 || p.InFlight != 3 || p.Ignored != 3 {
		t.Fatalf("contadores: surplus=%d in_flight=%d ignored=%d (esperaba 1, 3, 3)", p.Surplus, p.InFlight, p.Ignored)
	}
}

// I7: sobre inventarios y registros aleatorios, jamás se propone borrar un blob registrado con su
// checksum ni el blob del attempt vigente de un job no terminal.
func TestPlanOrphansNeverDeletesLiveDataProperty(t *testing.T) {
	for seed := int64(1); seed <= 400; seed++ {
		r := rand.New(rand.NewSource(seed))
		jobs := map[string]meta.Job{}
		registered := map[string]meta.BlobRef{}
		blobs := map[string]meta.InvEntry{}
		var live []string // claves que NO se pueden borrar
		for i := 0; i < 8; i++ {
			id := fmt.Sprintf("j%d", i)
			cur := 1 + r.Intn(3)
			st := []string{meta.StatusPending, meta.StatusRunning, meta.StatusSucceeded, meta.StatusFailed}[r.Intn(4)]
			jobs[id] = meta.Job{ID: id, Status: st, Attempt: cur}
			for att := 1; att <= 3; att++ {
				k := fmt.Sprintf("models/%s/%d/m", id, att)
				blobs[k] = entry(k, ck, int64(r.Intn(200_000)))
				if r.Intn(5) == 0 {
					registered[k] = meta.BlobRef{Kind: "model", ID: k, Key: k, Checksum: ck, Replicas: []string{"n1"}}
					live = append(live, k)
				} else if (st == meta.StatusPending || st == meta.StatusRunning) && att >= cur {
					live = append(live, k)
				}
			}
		}
		p := meta.PlanOrphans(meta.OrphanInput{Obs: map[string]meta.StoreObs{"n1": {Reachable: true, Blobs: blobs}},
			Registered: registered, Jobs: jobs, DatasetKey: map[string]string{}, ModelGrace: 30 * time.Second, DatasetGrace: time.Hour})
		for _, d := range p.Deletes {
			if contains(live, d.Key) {
				t.Fatalf("seed %d: propuso borrar %s (%s), que está vivo", seed, d.Key, d.Reason)
			}
		}
	}
}

// --- bucle del líder con un store simulado ----------------------------------------------------

type fakeStores struct {
	mu       sync.Mutex
	up       map[string]bool
	blobs    map[string]map[string]meta.InvEntry
	pullFail map[string]bool
	invCalls int
}

func newFakeStores() *fakeStores {
	f := &fakeStores{up: map[string]bool{}, blobs: map[string]map[string]meta.InvEntry{}, pullFail: map[string]bool{}}
	for _, n := range five {
		f.up[n], f.blobs[n] = true, map[string]meta.InvEntry{}
	}
	return f
}

func (f *fakeStores) put(node, k, sum string, ageMS int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.blobs[node][k] = meta.InvEntry{Key: k, Checksum: sum, AgeMS: ageMS}
}
func (f *fakeStores) has(node, k string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.blobs[node][k]
	return ok
}
func (f *fakeStores) setUp(node string, v bool) { f.mu.Lock(); f.up[node] = v; f.mu.Unlock() }

func (f *fakeStores) Inventory(_ context.Context, node string) ([]meta.InvEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.invCalls++
	if !f.up[node] {
		return nil, errors.New("connection refused")
	}
	var out []meta.InvEntry
	for _, e := range f.blobs[node] {
		out = append(out, e)
	}
	return out, nil
}

func (f *fakeStores) Pull(_ context.Context, target, k, from, sum string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	src, ok := f.blobs[from][k]
	switch {
	case !f.up[target] || !f.up[from]:
		return errors.New("connection refused")
	case !ok || src.Checksum != sum:
		return errors.New("source_unavailable")
	case f.pullFail[target]:
		return errors.New("fallo inyectado")
	}
	if old, exists := f.blobs[target][k]; exists && old.Checksum != sum {
		return errors.New("blob_conflict")
	}
	f.blobs[target][k] = meta.InvEntry{Key: k, Checksum: sum}
	return nil
}

func (f *fakeStores) Delete(_ context.Context, node, k, sum string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.up[node] {
		return errors.New("connection refused")
	}
	if e, ok := f.blobs[node][k]; ok && e.Checksum == sum {
		delete(f.blobs[node], k)
	}
	return nil
}

type stateBackend struct {
	mu      sync.Mutex // Raft serializa los Apply; el backend de pruebas también
	e       *env
	readErr error
	pre     func() // se ejecuta justo antes de la primera propuesta (simula una carrera)
}

func (b *stateBackend) Propose(_ context.Context, data []byte) (any, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.pre != nil {
		h := b.pre
		b.pre = nil
		h()
	}
	b.e.idx++
	return b.e.s.Apply(b.e.idx, data), nil
}
func (b *stateBackend) Read(_ context.Context, fn func()) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.readErr != nil {
		return b.readErr
	}
	fn()
	return nil
}

type rig struct {
	e    *env
	fs   *fakeStores
	clk  *clock.Manual
	be   *stateBackend
	rp   *meta.Repairer
	term uint64
}

func newRig(t *testing.T) (*rig, string) {
	e := newEnv(t)
	mid := commitJ(e) // job j SUCCEEDED, modelo con réplicas n1,n2,n3
	fs := newFakeStores()
	for _, n := range []string{"n1", "n2", "n3"} {
		fs.put(n, "models/j/1/m", "sha256:models/j/1/m", 500_000)
	}
	r := &rig{e: e, fs: fs, clk: clock.NewManual(T0), be: &stateBackend{e: e}, term: 1}
	r.rp = &meta.Repairer{Rep: r.be, State: e.s, Clock: r.clk, Stores: fs, Nodes: five, Cfg: meta.DefaultRepairSettings(3),
		Term: func() uint64 { return r.term }, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	return r, mid
}

func replicasOf(t *testing.T, r *rig, mid string) string {
	m, ok := r.e.s.Model(mid)
	if !ok {
		t.Fatal("modelo desaparecido")
	}
	return strings.Join(m.Artifact.Replicas, ",")
}

func TestRepairerRestoresRFAfterTwoStoresFail(t *testing.T) {
	r, mid := newRig(t)
	ctx := context.Background()
	if rep := r.rp.Tick(ctx); !rep.Graced || rep.UnderReplicated != 0 || rep.Repaired != 0 {
		t.Fatalf("tick sano: %+v", rep)
	}
	r.fs.setUp("n2", false)
	r.fs.setUp("n3", false) // dos fallos simultáneos
	if rep := r.rp.Tick(ctx); rep.UnderReplicated != 1 || rep.Repaired != 0 {
		t.Fatalf("bajo la gracia solo se sospecha: %+v", rep)
	}
	if got := replicasOf(t, r, mid); got != "n1,n2,n3" {
		t.Fatalf("el registro no debe cambiar antes de la gracia: %s", got)
	}
	r.clk.Advance(6 * time.Second)
	if rep := r.rp.Tick(ctx); rep.Repaired != 1 {
		t.Fatalf("tras la gracia debe reparar: %+v", rep)
	}
	got := replicasOf(t, r, mid)
	if got != "n1,n4,n5" && got != "n1,n5,n4" {
		t.Fatalf("réplicas tras reparar: %s (solo n4 y n5 podían recibir)", got)
	}
	if !r.fs.has("n4", "models/j/1/m") || !r.fs.has("n5", "models/j/1/m") {
		t.Fatal("el blob debía estar físicamente en n4 y n5")
	}
	if rep := r.rp.Tick(ctx); rep.UnderReplicated != 0 || rep.Repaired != 0 {
		t.Fatalf("debe converger: %+v", rep)
	}
	// n2 vuelve con su copia: es un excedente que se tolera, no se borra
	r.fs.setUp("n2", true)
	if rep := r.rp.Tick(ctx); rep.Surplus != 1 || rep.Deleted != 0 || !r.fs.has("n2", "models/j/1/m") {
		t.Fatalf("excedente: %+v", rep)
	}
	if err := r.e.s.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

// Una elección no cuenta contra la gracia: un líder nuevo vuelve a contar desde cero.
func TestRepairerNewLeaderRestartsGrace(t *testing.T) {
	r, mid := newRig(t)
	ctx := context.Background()
	r.rp.Tick(ctx)
	r.fs.setUp("n3", false)
	r.rp.Tick(ctx) // observado caído en t0
	r.clk.Advance(4 * time.Second)
	r.term++ // líder nuevo
	if rep := r.rp.Tick(ctx); !rep.Graced || rep.Repaired != 0 {
		t.Fatalf("líder nuevo: %+v", rep)
	}
	r.clk.Advance(4 * time.Second) // 8 s desde el fallo real, pero solo 4 desde el líder nuevo
	if rep := r.rp.Tick(ctx); rep.Repaired != 0 {
		t.Fatalf("no debe reparar todavía: %+v", rep)
	}
	r.clk.Advance(2 * time.Second)
	if rep := r.rp.Tick(ctx); rep.Repaired != 1 {
		t.Fatalf("a los 6 s del líder nuevo sí: %+v", rep)
	}
	if got := replicasOf(t, r, mid); strings.Contains(got, "n3") || len(strings.Split(got, ",")) != 3 {
		t.Fatalf("réplicas: %s", got)
	}
}

// Una copia fallida no pierde la réplica inalcanzable registrada hasta que el conjunto llega a 3.
func TestRepairerPartialPullKeepsUnreachableReplica(t *testing.T) {
	r, mid := newRig(t)
	ctx := context.Background()
	r.rp.Tick(ctx)
	r.fs.setUp("n2", false)
	r.fs.setUp("n3", false)
	r.rp.Tick(ctx)
	r.clk.Advance(6 * time.Second)
	r.fs.pullFail["n4"] = true
	if rep := r.rp.Tick(ctx); rep.Repaired != 1 || rep.PullsFailed < 1 {
		t.Fatalf("copia parcial: %+v", rep)
	}
	if got := replicasOf(t, r, mid); got != "n1,n5,n2" {
		t.Fatalf("debe conservar n2 (inalcanzable) hasta llegar a 3: %s", got)
	}
	r.fs.pullFail["n4"] = false
	if rep := r.rp.Tick(ctx); rep.Repaired != 1 {
		t.Fatalf("segundo intento: %+v", rep)
	}
	if got := replicasOf(t, r, mid); got != "n1,n5,n4" {
		t.Fatalf("al llegar a 3 se suelta n2: %s", got)
	}
}

// Carrera: el registro cambia entre el plan y la propuesta. El CAS lo rechaza y no se pisa nada.
func TestRepairerLosesTheCASRaceHarmlessly(t *testing.T) {
	r, mid := newRig(t)
	ctx := context.Background()
	r.rp.Tick(ctx)
	r.fs.setUp("n3", false)
	r.rp.Tick(ctx)
	r.clk.Advance(6 * time.Second)
	r.be.pre = func() {
		r.e.ok(meta.SetReplicas{Kind: "model", ID: mid, Expect: []string{"n1", "n2", "n3"}, Replicas: []string{"n1", "n2", "n5"}})
	}
	if rep := r.rp.Tick(ctx); rep.Repaired != 0 {
		t.Fatalf("la propuesta debía ser rechazada: %+v", rep)
	}
	if got := replicasOf(t, r, mid); got != "n1,n2,n5" {
		t.Fatalf("el estado del otro escritor debe prevalecer: %s", got)
	}
}

// Control positivo del reconciliador: el contador pasa de 0 a 1 y vuelve a 0; el blob del attempt
// vigente de un job en curso NO se toca.
func TestRepairerDeletesOrphanButKeepsInFlightAttempt(t *testing.T) {
	r, _ := newRig(t)
	ctx := context.Background()
	r.e.submit("j2")
	r.e.run("j2", "w2")                          // RUNNING, attempt 1
	r.fs.put("n4", "models/j9/1/m", ck, 40_000)  // job desconocido: huérfano
	r.fs.put("n5", "models/j2/1/m", ck, 100_000) // attempt vigente de un job en curso
	if rep := r.rp.Tick(ctx); rep.Deleted != 1 || r.fs.has("n4", "models/j9/1/m") {
		t.Fatalf("debía borrar el huérfano: %+v", rep)
	}
	if !r.fs.has("n5", "models/j2/1/m") {
		t.Fatal("el blob del attempt vigente se borró (pérdida de datos en vuelo)")
	}
	if rep := r.rp.Tick(ctx); rep.Deleted != 0 || rep.InFlight != 1 {
		t.Fatalf("el contador debe volver a 0: %+v", rep)
	}
}

func TestRepairerDoesNothingWhenNotLeader(t *testing.T) {
	r, _ := newRig(t)
	r.be.readErr = errors.New("not_leader")
	if rep := r.rp.Tick(context.Background()); rep.Err == nil || r.fs.invCalls != 0 {
		t.Fatalf("un seguidor no sondea: %+v inventarios=%d", rep, r.fs.invCalls)
	}
	r.rp.Cfg.RF = 0
	r.be.readErr = nil
	if rep := r.rp.Tick(context.Background()); rep.Err != nil || r.fs.invCalls != 0 {
		t.Fatalf("RF=0 desactiva el reparador: %+v", rep)
	}
}

func TestRepairerCapsRepairsPerTick(t *testing.T) {
	r, _ := newRig(t)
	ctx := context.Background()
	for i := 0; i < 4; i++ { // 4 datasets más, cada uno con 3 réplicas
		id := fmt.Sprintf("d-x%d", i)
		k := "datasets/" + id + "/data"
		r.e.ok(meta.CreateDataset{ID: id, Name: id, Path: "p", Format: "csv", Checksum: ck, BlobKey: k, Replicas: []string{"n1", "n2", "n3"}, MinReplicas: 3, At: T0})
		for _, n := range []string{"n1", "n2", "n3"} {
			r.fs.put(n, k, ck, 500_000)
		}
	}
	r.rp.Tick(ctx)
	r.fs.setUp("n3", false)
	r.rp.Tick(ctx)
	r.clk.Advance(6 * time.Second)
	rep := r.rp.Tick(ctx)
	if rep.Repaired != r.rp.Cfg.Parallel || rep.UnderReplicated != 5 {
		t.Fatalf("debe reparar como mucho Parallel=%d por tick: %+v", r.rp.Cfg.Parallel, rep)
	}
	for i := 0; i < 5; i++ {
		r.rp.Tick(ctx)
	}
	if rep := r.rp.Tick(ctx); rep.UnderReplicated != 0 {
		t.Fatalf("debe converger en varios ticks: %+v", rep)
	}
}

func TestLoadRepairSettings(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	s, err := meta.LoadRepairSettings(env(nil), 3)
	if err != nil || s != meta.DefaultRepairSettings(3) || s.StoreGrace != 5*time.Second {
		t.Fatalf("%+v %v", s, err)
	}
	s, err = meta.LoadRepairSettings(env(map[string]string{"STORM_META_STORE_GRACE_MS": "8000", "STORM_META_REPAIR_PARALLEL": "4"}), 3)
	if err != nil || s.StoreGrace != 8*time.Second || s.Parallel != 4 {
		t.Fatalf("%+v %v", s, err)
	}
	if _, err = meta.LoadRepairSettings(env(map[string]string{"STORM_META_STORE_GRACE_MS": "0", "STORM_META_MAX_DELETES": "x"}), 3); err == nil ||
		!strings.Contains(err.Error(), "STORE_GRACE") || !strings.Contains(err.Error(), "MAX_DELETES") {
		t.Fatalf("debe informar de todos los errores: %v", err)
	}
}

// HTTPStores contra dos store reales: inventario, pull, borrado condicionado y errores.
func TestHTTPStoresAgainstRealStores(t *testing.T) {
	type node struct {
		st  *store.Store
		srv *httptest.Server
	}
	nodes := map[string]*node{}
	peers := map[string]string{}
	for _, id := range []string{"n1", "n2"} {
		clk := clock.NewManual(time.Unix(1_800_000_000, 0))
		st, err := store.Open(store.Options{Root: t.TempDir(), Clock: clk})
		if err != nil {
			t.Fatal(err)
		}
		mux := http.NewServeMux()
		(&store.Server{Store: st, Auth: httpx.NewAuthenticator("tc", "tw", "tn"), Self: id, Peers: peers, NodeToken: "tn",
			Transfer: 5 * time.Second, MaxBlob: 1 << 20, Clock: clk, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}).Register(mux)
		srv := httptest.NewServer(mux)
		t.Cleanup(srv.Close)
		nodes[id] = &node{st, srv}
		peers[id] = strings.TrimPrefix(srv.URL, "http://")
	}
	data := []byte("modelo")
	sum := "sha256:" + fmt.Sprintf("%x", sha256sum(data))
	if _, err := nodes["n1"].st.Put("models/j/1/m", sum, strings.NewReader(string(data))); err != nil {
		t.Fatal(err)
	}
	h := &meta.HTTPStores{Peers: peers, Token: "tn", RPC: time.Second, PullTimeout: 5 * time.Second}
	ctx := context.Background()
	inv, err := h.Inventory(ctx, "n1")
	if err != nil || len(inv) != 1 || inv[0].Key != "models/j/1/m" || inv[0].Checksum != sum {
		t.Fatalf("inventario: %+v %v", inv, err)
	}
	if inv2, err := h.Inventory(ctx, "n2"); err != nil || len(inv2) != 0 {
		t.Fatalf("inventario vacío: %+v %v", inv2, err)
	}
	if err := h.Pull(ctx, "n2", "models/j/1/m", "n1", sum); err != nil {
		t.Fatal(err)
	}
	if _, err := nodes["n2"].st.Stat("models/j/1/m"); err != nil {
		t.Fatalf("el pull no dejó el blob: %v", err)
	}
	if err := h.Pull(ctx, "n2", "models/j/9/m", "n1", sum); err == nil {
		t.Fatal("pull de un blob que el origen no tiene debe fallar")
	}
	if err := h.Delete(ctx, "n2", "models/j/1/m", "sha256:"+strings.Repeat("0", 64)); err == nil {
		t.Fatal("borrar con otro checksum debe fallar (409)")
	}
	if err := h.Delete(ctx, "n2", "models/j/1/m", sum); err != nil {
		t.Fatal(err)
	}
	if err := h.Delete(ctx, "n2", "models/j/1/m", sum); err != nil {
		t.Fatalf("borrar lo ya borrado es éxito: %v", err)
	}
	nodes["n1"].srv.Close()
	if _, err := h.Inventory(ctx, "n1"); err == nil {
		t.Fatal("un store caído debe dar error")
	}
	if _, err := h.Inventory(ctx, "n9"); err == nil {
		t.Fatal("un store desconocido debe dar error")
	}
}

func sha256sum(b []byte) [32]byte { return sha256.Sum256(b) }
