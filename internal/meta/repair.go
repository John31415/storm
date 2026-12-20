package meta

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/John31415/storm/internal/clock"
)

// Reparador y reconciliador de huérfanos (docs/STORE.md §10 y §11). Corren SOLO en el líder de
// meta. La decisión está en funciones PURAS (PlanRepair, PlanOrphans): reciben una observación
// de los store y una instantánea del registro y devuelven acciones, sin red ni reloj. El bucle
// (Repairer) observa, planifica y ejecuta; toda mutación del registro es un set_replicas CAS,
// así que un tick duplicado o un líder viejo con una vista desfasada es inocuo.

// InvEntry es una entrada del inventario de un store (GET /v1/inventory).
type InvEntry struct {
	Key      string `json:"key"`
	Size     int64  `json:"size"`
	Checksum string `json:"checksum"`
	AgeMS    int64  `json:"age_ms"`
}

// StoreObs es lo que el líder sabe de un store en este tick. DownFor lo mide el líder con su
// reloj desde el primer fallo consecutivo (un líder nuevo lo reinicia: la elección no cuenta).
type StoreObs struct {
	Reachable bool
	DownFor   time.Duration
	Blobs     map[string]InvEntry
}

// BlobRef es un blob registrado en meta (artefacto de un modelo o blob de un dataset).
type BlobRef struct {
	Kind     string // "model" | "dataset"
	ID       string
	Key      string
	Checksum string
	Replicas []string
}

type RepairAction struct {
	Ref       BlobRef
	Confirmed []string // réplicas registradas que tienen el blob con el checksum correcto
	Retain    []string // réplicas registradas inalcanzables: se conservan si el conjunto no llega a RF
	Source    string
	Targets   []string
}

type RepairPlan struct {
	Actions         []RepairAction
	UnderReplicated int       // blobs con menos de RF réplicas confirmadas (incluye los que esperan la gracia)
	Lost            []BlobRef // sin ninguna copia accesible y sin esperanza: alarma
}

// rank ordena ids por sha256(key ‖ 0 ‖ id): rendezvous determinista (mismo criterio que el cliente).
func rank(key string, ids []string) []string {
	type pair struct {
		id string
		h  [32]byte
	}
	ps := make([]pair, 0, len(ids))
	for _, id := range ids {
		ps = append(ps, pair{id, sha256.Sum256([]byte(key + "\x00" + id))})
	}
	sort.Slice(ps, func(i, j int) bool {
		if d := bytes.Compare(ps[i].h[:], ps[j].h[:]); d != 0 {
			return d < 0
		}
		return ps[i].id < ps[j].id
	})
	out := make([]string, len(ps))
	for i, p := range ps {
		out[i] = p.id
	}
	return out
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func inList(l []string, s string) bool {
	for _, x := range l {
		if x == s {
			return true
		}
	}
	return false
}

// PlanRepair decide qué blobs hay que copiar y a dónde. Un replica registrado es:
//   - confirmado: su store responde y lo anuncia con el checksum registrado;
//   - perdido ya: su store responde y no lo tiene (o tiene otro contenido): no hay que esperar;
//   - dudoso: su store no responde desde hace menos de grace: es sospecha, no prueba;
//   - perdido por ausencia: inalcanzable desde hace ≥ grace.
//
// Solo se actúa si hay al menos un perdido y menos de rf confirmados. Con 0 confirmados y algún
// dudoso se espera: puede volver.
func PlanRepair(refs []BlobRef, obs map[string]StoreObs, rf int, grace time.Duration) RepairPlan {
	var plan RepairPlan
	var reachable []string
	for _, n := range sortedKeys(obs) {
		if obs[n].Reachable {
			reachable = append(reachable, n)
		}
	}
	for _, ref := range refs {
		var confirmed, unreachable []string
		lost := 0
		for _, n := range ref.Replicas {
			o := obs[n] // valor cero (nodo ausente de obs) = inalcanzable sin historial: dudoso
			if !o.Reachable {
				unreachable = append(unreachable, n)
				if o.DownFor >= grace {
					lost++
				}
				continue
			}
			if e, ok := o.Blobs[ref.Key]; ok && e.Checksum == ref.Checksum {
				confirmed = append(confirmed, n)
			} else {
				lost++
			}
		}
		if len(confirmed) >= rf {
			continue
		}
		plan.UnderReplicated++
		if len(confirmed) == 0 {
			if lost == len(ref.Replicas) {
				plan.Lost = append(plan.Lost, ref)
			}
			continue // sin origen no hay nada que copiar
		}
		if lost == 0 {
			continue // solo dudosos: esperar a la gracia
		}
		var cands []string
		for _, n := range reachable {
			if !inList(confirmed, n) {
				cands = append(cands, n)
			}
		}
		cands = rank(ref.Key, cands)
		need := rf - len(confirmed)
		if len(cands) > need {
			cands = cands[:need]
		}
		if len(cands) == 0 {
			continue
		}
		plan.Actions = append(plan.Actions, RepairAction{Ref: ref, Confirmed: confirmed, Retain: unreachable,
			Source: confirmed[0], Targets: cands})
	}
	// Primero el blob con MENOS copias confirmadas: es el que una nueva caída destruiría antes.
	sort.SliceStable(plan.Actions, func(i, j int) bool { return len(plan.Actions[i].Confirmed) < len(plan.Actions[j].Confirmed) })
	return plan
}

// NextReplicas calcula el conjunto a registrar tras copiar a `copied`: confirmados + copiados;
// los inalcanzables solo se conservan (hasta rf) si aun así no se llega a rf, por si el nodo
// vuelve con su copia (F2). Nunca pierde un confirmado.
func (a RepairAction) NextReplicas(copied []string, rf int) []string {
	out := make([]string, 0, rf)
	add := func(id string) {
		if !inList(out, id) {
			out = append(out, id)
		}
	}
	for _, id := range a.Confirmed {
		add(id)
	}
	for _, id := range copied {
		add(id)
	}
	for _, id := range a.Retain {
		if len(out) >= rf {
			break
		}
		add(id)
	}
	return out
}

// --- reconciliación de huérfanos ----------------------------------------------------------------

type OrphanInput struct {
	Obs          map[string]StoreObs
	Registered   map[string]BlobRef // por clave de blob
	Jobs         map[string]Job
	DatasetKey   map[string]string // id de dataset -> blob_key registrado ("" si se registró por ruta)
	ModelGrace   time.Duration
	DatasetGrace time.Duration
}

type DeleteAction struct{ Node, Key, Checksum, Reason string }

type OrphanPlan struct {
	Deletes  []DeleteAction
	Surplus  int // copias de blobs registrados en nodos que ya no figuran como réplica: se toleran
	InFlight int // blobs que podrían estar a punto de registrarse: se conservan
	Ignored  int
}

// PlanOrphans decide qué blobs borrar. NUNCA propone borrar: un blob registrado con el checksum
// registrado, ni el blob del attempt vigente de un job no terminal. No promueve nada: las
// métricas viven solo en el worker que murió (docs/STORE.md D3).
func PlanOrphans(in OrphanInput) OrphanPlan {
	var p OrphanPlan
	for _, n := range sortedKeys(in.Obs) {
		o := in.Obs[n]
		if !o.Reachable {
			continue
		}
		for _, k := range sortedKeys(o.Blobs) {
			e := o.Blobs[k]
			del := func(reason string) {
				p.Deletes = append(p.Deletes, DeleteAction{Node: n, Key: k, Checksum: e.Checksum, Reason: reason})
			}
			if reg, ok := in.Registered[k]; ok {
				switch {
				case reg.Checksum != "" && e.Checksum != reg.Checksum:
					del("wrong_content") // contenido distinto del registrado: la verdad es el registro
				case inList(reg.Replicas, n):
				default:
					p.Surplus++
				}
				continue
			}
			segs := strings.Split(k, "/")
			switch segs[0] {
			case "models":
				att, err := 0, error(nil)
				if len(segs) >= 4 {
					att, err = strconv.Atoi(segs[2])
				}
				if len(segs) < 4 || err != nil || att < 1 {
					p.Ignored++
					continue
				}
				if e.AgeMS < in.ModelGrace.Milliseconds() {
					p.InFlight++
					continue
				}
				j, found := in.Jobs[segs[1]]
				switch {
				case !found:
					del("job_unknown")
				case j.Status == StatusSucceeded || j.Status == StatusFailed:
					del("job_terminal")
				case att < j.Attempt:
					del("stale_attempt") // fencing: ese attempt ya no puede hacer commit
				default:
					p.InFlight++ // attempt vigente de un job no terminal
				}
			case "datasets":
				if len(segs) < 3 {
					p.Ignored++
					continue
				}
				bk, known := in.DatasetKey[segs[1]]
				switch {
				case known && bk == "":
					p.Ignored++ // dataset registrado por ruta: este blob no es suyo
				case known:
					if e.AgeMS >= in.ModelGrace.Milliseconds() {
						del("dataset_superseded")
					} else {
						p.InFlight++
					}
				default:
					if e.AgeMS >= in.DatasetGrace.Milliseconds() {
						del("dataset_unregistered")
					} else {
						p.InFlight++
					}
				}
			default:
				p.Ignored++
			}
		}
	}
	return p
}

// --- bucle del líder ----------------------------------------------------------------------------

// StoreAPI es lo que el reparador necesita de los store (HTTPStores la implementa).
type StoreAPI interface {
	Inventory(ctx context.Context, node string) ([]InvEntry, error)
	Pull(ctx context.Context, target, key, from, checksum string) error
	Delete(ctx context.Context, node, key, checksum string) error
}

// RepairSettings: docs/STORE.md §12. RF = 0 desactiva el reparador (tests y herramientas).
type RepairSettings struct {
	RF                 int
	Tick               time.Duration
	StoreGrace         time.Duration
	ModelOrphanGrace   time.Duration
	DatasetOrphanGrace time.Duration
	RPC                time.Duration // inventario y borrado
	Pull               time.Duration // una copia entre store
	Parallel           int           // copias simultáneas máximas por tick (backpressure, F16)
	MaxDeletes         int
	Busy               time.Duration // pausa entre ticks mientras se avance y quede trabajo
}

func DefaultRepairSettings(rf int) RepairSettings {
	return RepairSettings{RF: rf, Tick: 2 * time.Second, StoreGrace: 5 * time.Second, ModelOrphanGrace: 30 * time.Second,
		DatasetOrphanGrace: 10 * time.Minute, RPC: time.Second, Pull: 65 * time.Second, Parallel: 2, MaxDeletes: 16, Busy: 200 * time.Millisecond}
}

// LoadRepairSettings lee STORM_META_REPAIR_TICK_MS, STORM_META_STORE_GRACE_MS,
// STORM_META_ORPHAN_GRACE_MS, STORM_META_DATASET_ORPHAN_GRACE_MS, STORM_META_STORE_RPC_MS,
// STORM_META_REPAIR_PARALLEL y STORM_META_MAX_DELETES. Todos los errores a la vez.
func LoadRepairSettings(getenv func(string) string, rf int) (RepairSettings, error) {
	s := DefaultRepairSettings(rf)
	var errs []string
	pos := func(key string) (int, bool) {
		raw := strings.TrimSpace(getenv(key))
		if raw == "" {
			return 0, false
		}
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			errs = append(errs, fmt.Sprintf("%s inválido: %q (se espera un entero > 0)", key, raw))
			return 0, false
		}
		return n, true
	}
	for _, f := range []struct {
		key string
		dst *time.Duration
	}{
		{"STORM_META_REPAIR_TICK_MS", &s.Tick}, {"STORM_META_STORE_GRACE_MS", &s.StoreGrace},
		{"STORM_META_ORPHAN_GRACE_MS", &s.ModelOrphanGrace}, {"STORM_META_DATASET_ORPHAN_GRACE_MS", &s.DatasetOrphanGrace},
		{"STORM_META_STORE_RPC_MS", &s.RPC}, {"STORM_META_REPAIR_BUSY_MS", &s.Busy},
	} {
		if n, ok := pos(f.key); ok {
			*f.dst = time.Duration(n) * time.Millisecond
		}
	}
	if n, ok := pos("STORM_META_REPAIR_PARALLEL"); ok {
		s.Parallel = n
	}
	if n, ok := pos("STORM_META_MAX_DELETES"); ok {
		s.MaxDeletes = n
	}
	if len(errs) > 0 {
		return RepairSettings{}, fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return s, nil
}

type Repairer struct {
	Rep    Backend
	State  *State
	Clock  clock.Clock
	Stores StoreAPI
	Nodes  []string // los store, ordenados por node_id
	Cfg    RepairSettings
	Term   func() uint64
	Log    *slog.Logger

	lastTerm uint64
	down     map[string]time.Time // primer fallo consecutivo por store; solo lo toca Tick
}

type RepairReport struct {
	Reachable, UnderReplicated, Repaired, PullsFailed, Lost, Deleted, Surplus, InFlight, Pending int
	Graced                                                                                       bool
	Err                                                                                          error
}

func (rp *Repairer) log() *slog.Logger {
	if rp.Log == nil {
		return slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return rp.Log
}

func (rp *Repairer) Run(ctx context.Context) {
	for {
		rep := rp.Tick(ctx)
		select {
		case <-ctx.Done():
			return
		case <-rp.Clock.After(NextWait(rep, rp.Cfg)):
		}
	}
}

// Tick: (1) comprueba que este nodo es líder; (2) INVENTARIO de los store; (3) lee el registro
// (después del inventario: ver PlanOrphans); (4) planifica; (5) ejecuta con topes por tick.
func (rp *Repairer) Tick(ctx context.Context) RepairReport {
	var rep RepairReport
	if rp.Cfg.RF <= 0 {
		return rep
	}
	if err := rp.Rep.Read(ctx, func() {}); err != nil {
		rep.Err = err // no es líder o sin mayoría: no se sondea nada
		return rep
	}
	now := rp.Clock.Now()
	if term := rp.Term(); rp.down == nil || term != rp.lastTerm {
		rp.down, rp.lastTerm, rep.Graced = map[string]time.Time{}, term, true // la elección no cuenta contra la gracia
		rp.log().Info("repair_grace", "event", "repair_grace", "term", term)
	}

	type probe struct {
		node    string
		entries []InvEntry
		err     error
	}
	ch := make(chan probe, len(rp.Nodes))
	for _, n := range rp.Nodes {
		go func(n string) {
			e, err := rp.Stores.Inventory(ctx, n)
			ch <- probe{n, e, err}
		}(n)
	}
	obs := make(map[string]StoreObs, len(rp.Nodes))
	for range rp.Nodes {
		p := <-ch
		if p.err != nil {
			if _, was := rp.down[p.node]; !was {
				rp.down[p.node] = now
				rp.log().Info("store_unreachable", "event", "store_unreachable", "peer", p.node, "error", p.err.Error())
			}
			obs[p.node] = StoreObs{Reachable: false, DownFor: now.Sub(rp.down[p.node])}
			continue
		}
		if _, was := rp.down[p.node]; was {
			delete(rp.down, p.node)
			rp.log().Info("store_reachable", "event", "store_reachable", "peer", p.node)
		}
		m := make(map[string]InvEntry, len(p.entries))
		for _, e := range p.entries {
			m[e.Key] = e
		}
		obs[p.node] = StoreObs{Reachable: true, Blobs: m}
		rep.Reachable++
	}

	var models []ModelView
	var datasets []Dataset
	var jobs []Job
	if err := rp.Rep.Read(ctx, func() { models, datasets, jobs = rp.State.Models(""), rp.State.Datasets(), rp.State.Jobs() }); err != nil {
		rep.Err = err
		return rep
	}
	var refs []BlobRef
	registered := map[string]BlobRef{}
	datasetKey := map[string]string{}
	for _, m := range models {
		r := BlobRef{Kind: "model", ID: m.ID, Key: m.Artifact.Key, Checksum: m.Artifact.Checksum, Replicas: m.Artifact.Replicas}
		registered[r.Key] = r
		if len(r.Replicas) > 0 {
			refs = append(refs, r)
		}
	}
	for _, d := range datasets {
		datasetKey[d.ID] = d.BlobKey
		if d.BlobKey == "" {
			continue
		}
		r := BlobRef{Kind: "dataset", ID: d.ID, Key: d.BlobKey, Checksum: d.Checksum, Replicas: d.Replicas}
		registered[r.Key] = r
		if len(r.Replicas) > 0 && r.Checksum != "" {
			refs = append(refs, r)
		}
	}
	jm := make(map[string]Job, len(jobs))
	for _, j := range jobs {
		jm[j.ID] = j
	}

	plan := PlanRepair(refs, obs, rp.Cfg.RF, rp.Cfg.StoreGrace)
	orph := PlanOrphans(OrphanInput{Obs: obs, Registered: registered, Jobs: jm, DatasetKey: datasetKey,
		ModelGrace: rp.Cfg.ModelOrphanGrace, DatasetGrace: rp.Cfg.DatasetOrphanGrace})
	rep.UnderReplicated, rep.Lost, rep.Surplus, rep.InFlight = plan.UnderReplicated, len(plan.Lost), orph.Surplus, orph.InFlight
	for _, l := range plan.Lost {
		rp.log().Error("blob_unrecoverable", "event", "blob_unrecoverable", "key", l.Key, "replicas", l.Replicas)
	}

	actions := plan.Actions
	if len(actions) > rp.Cfg.Parallel {
		actions = actions[:rp.Cfg.Parallel] // el resto, en el siguiente tick
	}
	rep.Pending = len(plan.Actions) - len(actions)
	var wg sync.WaitGroup
	var mu sync.Mutex
	for _, a := range actions {
		wg.Add(1)
		go func(a RepairAction) {
			defer wg.Done()
			ok, failed := rp.repair(ctx, a)
			mu.Lock()
			rep.PullsFailed += failed
			if ok {
				rep.Repaired++
			}
			mu.Unlock()
		}(a)
	}
	wg.Wait()

	deletes := orph.Deletes
	if len(deletes) > rp.Cfg.MaxDeletes {
		deletes = deletes[:rp.Cfg.MaxDeletes]
	}
	for _, d := range deletes {
		if err := rp.Stores.Delete(ctx, d.Node, d.Key, d.Checksum); err != nil {
			rp.log().Warn("orphan_delete_failed", "event", "orphan_delete_failed", "peer", d.Node, "key", d.Key, "error", err.Error())
			continue
		}
		rep.Deleted++
		rp.log().Info("orphan_deleted", "event", "orphan_deleted", "peer", d.Node, "key", d.Key, "reason", d.Reason)
	}
	lvl := slog.LevelDebug
	if rep.UnderReplicated > 0 || len(orph.Deletes) > 0 || rep.Lost > 0 {
		lvl = slog.LevelInfo
	}
	rp.log().Log(ctx, lvl, "repair_scan", "event", "repair_scan", "reachable", rep.Reachable, "under_replicated", rep.UnderReplicated,
		"repaired", rep.Repaired, "pulls_failed", rep.PullsFailed, "orphans_deleted", rep.Deleted, "surplus", rep.Surplus, "in_flight", rep.InFlight)
	return rep
}

// repair copia el blob a los destinos y registra el nuevo conjunto con un set_replicas CAS.
func (rp *Repairer) repair(ctx context.Context, a RepairAction) (registered bool, pullsFailed int) {
	var copied []string
	for _, t := range a.Targets {
		done := false
		for _, src := range a.Confirmed { // si un origen falla, se prueba otro confirmado
			if err := rp.Stores.Pull(ctx, t, a.Ref.Key, src, a.Ref.Checksum); err != nil {
				pullsFailed++
				rp.log().Warn("blob_pull_failed", "event", "blob_pull_failed", "key", a.Ref.Key, "from", src, "peer", t, "error", err.Error())
				continue
			}
			done = true
			break
		}
		if done {
			copied = append(copied, t)
		}
	}
	if len(copied) == 0 {
		return false, pullsFailed
	}
	next := a.NextReplicas(copied, rp.Cfg.RF)
	data, err := Encode(SetReplicas{Kind: a.Ref.Kind, ID: a.Ref.ID, Expect: append([]string(nil), a.Ref.Replicas...), Replicas: next})
	if err != nil {
		return false, pullsFailed
	}
	v, err := rp.Rep.Propose(ctx, data)
	if err != nil {
		rp.log().Warn("replicas_propose_unknown", "event", "replicas_propose_unknown", "key", a.Ref.Key, "error", err.Error())
		return false, pullsFailed // resultado desconocido: el siguiente tick lo reevalúa (el CAS es idempotente)
	}
	if res, _ := v.(Result); res.Err != nil {
		rp.log().Info("replicas_rejected", "event", "replicas_rejected", "key", a.Ref.Key, "error_code", res.Err.Code)
		return false, pullsFailed
	}
	rp.log().Info("blob_repaired", "event", "blob_repaired", "key", a.Ref.Key, "from", a.Source, "copied", copied, "replicas", next)
	return true, pullsFailed
}

// NextWait decide la pausa hasta el siguiente tick. Si el último tick AVANZÓ (reparó algo) y quedó
// trabajo por el tope Parallel, se reintenta pronto (Busy): sin ello el reparador solo repara
// Parallel blobs cada Tick y la ventana de vulnerabilidad crece con el backlog. Sin avance
// (pulls fallando, no es líder) se espera el Tick normal, para no girar en caliente.
func NextWait(rep RepairReport, cfg RepairSettings) time.Duration {
	if rep.Err == nil && rep.Repaired > 0 && rep.Pending > 0 && cfg.Busy > 0 {
		return cfg.Busy
	}
	return cfg.Tick
}
