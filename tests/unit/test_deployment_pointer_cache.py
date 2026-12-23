"""Política de lectura del puntero «modelo activo» (docs/API_REMOTA.md §6)."""

import time

import pytest

from storm.application.interfaces.cluster import ClusterUnavailable
from storm.application.interfaces.model_loader import ModelLoader
from storm.application.interfaces.model_repository import ModelNotFound, ModelRepository
from storm.application.services.deployment_service import DeploymentService, ModelNotDeployed
from storm.domain.model import Model


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


class Models(ModelRepository):
    """`meta` simulado: versiones de un nombre con un activo; cuenta lecturas; puede caer."""

    def __init__(self):
        self.models = {
            f"m{v}": Model(id=f"m{v}", name="n", version=v, job_id=f"j{v}",
                           artifact_path=f"p{v}", metrics={}, is_active=(v == 1))
            for v in (1, 2)
        }
        self.reads = 0
        self.down = False

    def _check(self):
        if self.down:
            raise ClusterUnavailable("sin quórum")

    def get(self, model_id):
        self._check()
        self.reads += 1
        return self.models.get(model_id)

    def list_by_name(self, name):
        self._check()
        return sorted(self.models.values(), key=lambda m: m.version)

    def set_active(self, name, model_id):
        self._check()
        for k, m in list(self.models.items()):
            self.models[k] = Model(**{**m.__dict__, "is_active": k == model_id})
        return self.models[model_id]

    def create(self, *a, **k): ...
    def get_by_job_id(self, job_id): ...
    def list(self): ...
    def get_active(self, name): ...


class Loader(ModelLoader):
    def __init__(self):
        self.loads = []

    def load(self, ref):
        self.loads.append(ref)
        return f"loaded:{ref}"


def make(ttl=1.0, stale=30.0, models=None, clock=None):
    models = models or Models()
    clock = clock or Clock()
    svc = DeploymentService(models, Loader(), active_ttl_s=ttl, stale_max_s=stale, monotonic=clock)
    return svc, models, clock


def test_fresh_view_is_served_without_asking_meta():
    svc, models, clock = make()
    svc.get_loaded("m1")
    clock.t = 0.9
    svc.get_loaded("m1")
    assert models.reads == 1
    clock.t = 1.1
    svc.get_loaded("m1")
    assert models.reads == 2


def test_ttl_zero_reads_meta_on_every_request():
    svc, models, _ = make(ttl=0.0, stale=0.0)
    for _ in range(3):
        svc.get_loaded("m1")
    assert models.reads == 3


def test_deploy_is_visible_immediately_on_the_same_node_even_with_a_long_ttl():
    """A4: read-your-writes en el nodo que despliega."""
    svc, models, _ = make(ttl=3600.0)
    svc.get_loaded("m1")
    svc.deploy("m2")
    reads = models.reads
    _, loaded = svc.get_loaded("m2")
    assert loaded == "loaded:p2" and models.reads == reads  # ni siquiera hace falta leer
    with pytest.raises(ModelNotDeployed):
        svc.get_loaded("m1")  # la versión anterior dejó de servirse en este nodo


def test_other_node_sees_the_new_pointer_within_ttl():
    """A5: la obsolescencia entre nodos está acotada por el TTL."""
    shared, clock = Models(), Clock()
    a, _, _ = make(models=shared, clock=clock)
    b, _, _ = make(models=shared, clock=clock)
    b.get_loaded("m1")  # B cachea que m1 es el activo (t=0)
    a.deploy("m2")  # A cambia el puntero en meta
    clock.t = 0.5
    b.get_loaded("m1")  # dentro del TTL: B aún sirve la versión anterior (declarado)
    clock.t = 1.01
    with pytest.raises(ModelNotDeployed):
        b.get_loaded("m1")  # pasado el TTL: B ya ve el puntero nuevo
    assert b.get_loaded("m2")[0].is_active


def test_meta_down_serves_the_old_view_until_stale_max_then_fails():
    svc, models, clock = make(ttl=1.0, stale=30.0)
    svc.get_loaded("m1")
    models.down = True
    clock.t = 10.0  # caducó el TTL pero no el máximo
    assert svc.get_loaded("m1")[0].id == "m1"
    clock.t = 30.0
    assert svc.get_loaded("m1")[0].id == "m1"
    clock.t = 30.5
    with pytest.raises(ClusterUnavailable):
        svc.get_loaded("m1")


def test_meta_down_without_any_prior_view_fails():
    svc, models, _ = make()
    models.down = True
    with pytest.raises(ClusterUnavailable):
        svc.get_loaded("m1")


def test_stale_if_error_disabled_with_zero_max():
    svc, models, clock = make(ttl=1.0, stale=0.0)
    svc.get_loaded("m1")
    models.down = True
    clock.t = 1.5
    with pytest.raises(ClusterUnavailable):
        svc.get_loaded("m1")


def test_unknown_model_is_not_cached_and_raises_not_found():
    svc, models, _ = make()
    with pytest.raises(ModelNotFound):
        svc.get_loaded("zzz")
    with pytest.raises(ModelNotFound):
        svc.get_loaded("zzz")
    assert models.reads == 2


def test_never_serves_a_model_that_was_not_active_when_last_read():
    svc, models, _ = make()
    with pytest.raises(ModelNotDeployed):
        svc.get_loaded("m2")  # m2 nunca fue activo: jamás se sirve
    models.down = True
    with pytest.raises(ModelNotDeployed):
        svc.get_loaded("m2")  # ni siquiera con meta caído


# --- modo degradado: cambio posterior a la medida A7 ----------------------------------------------

import threading  # noqa: E402


class BlockingModels(Models):
    """`get` puede quedarse esperando (meta sin quórum agota su plazo de 5 s) y cuenta las llamadas
    concurrentes: así se comprueba que las peticiones NO esperan y que solo hay un sondeo en vuelo."""

    def __init__(self):
        super().__init__()
        self.block = threading.Event()  # si está activo, get espera a `release`
        self.release = threading.Event()
        self.in_flight = 0
        self.max_in_flight = 0
        self._m = threading.Lock()

    def get(self, model_id):
        with self._m:
            self.in_flight += 1
            self.max_in_flight = max(self.max_in_flight, self.in_flight)
        try:
            if self.block.is_set():
                self.release.wait(0.3)  # «el plazo de meta» simulado; real: 5 s
                raise ClusterUnavailable("sin quórum (tras esperar el plazo)")
            return super().get(model_id)
        finally:
            with self._m:
                self.in_flight -= 1


def join_probes(svc, timeout=5):
    for t in list(svc._probe_threads.values()):
        t.join(timeout)


def test_degraded_requests_do_not_wait_for_meta_and_only_one_probe_runs():
    models = BlockingModels()
    svc, _, clock = make(ttl=1.0, stale=30.0, models=models)
    svc.get_loaded("m1")  # vista fresca
    models.block.set()
    clock.t = 1.5
    # La PRIMERA petición que descubre el corte sí espera (aquí: get lanza al soltar el plazo).
    models.release.set()
    svc.get_loaded("m1")  # falla -> modo degradado, sirve la vista vieja
    models.release.clear()
    assert "m1" in svc._degraded
    # A partir de aquí ninguna petición espera, aunque el sondeo siga bloqueado en meta.
    done = []
    for i in range(20):
        t0 = time.monotonic()
        clock.t = 2.0 + i * 0.1
        model, _ = svc.get_loaded("m1")
        done.append(time.monotonic() - t0)
        assert model.id == "m1"
    assert sum(done) < 1.0, done  # si esperasen a meta serían 20 x 0,3 s = 6 s
    assert models.max_in_flight == 1  # un único sondeo en vuelo (single-flight)
    models.release.set()
    join_probes(svc)


def test_degraded_without_a_usable_view_fails_fast_instead_of_waiting():
    models = BlockingModels()
    svc, _, clock = make(ttl=1.0, stale=30.0, models=models)
    svc.get_loaded("m1")
    models.down = True
    clock.t = 10.0
    svc.get_loaded("m1")  # descubre el corte (get lanza ClusterUnavailable al instante)
    models.block.set()
    clock.t = 31.0  # vista más vieja que stale_max
    t0 = time.monotonic()
    with pytest.raises(ClusterUnavailable):
        svc.get_loaded("m1")
    assert time.monotonic() - t0 < 0.2  # 503 inmediato; esperar a meta serían 0,3 s
    models.release.set()
    join_probes(svc)


def test_recovery_the_probe_refreshes_the_view_and_leaves_degraded_mode():
    models = BlockingModels()
    svc, _, clock = make(ttl=1.0, stale=30.0, models=models)
    svc.get_loaded("m1")
    models.down = True
    clock.t = 5.0
    svc.get_loaded("m1")  # degradado, sirve la vista vieja
    join_probes(svc)
    assert "m1" in svc._degraded
    models.down = False  # meta vuelve; mientras tanto, alguien desplegó m2
    models.set_active("n", "m2")
    clock.t = 6.0
    svc.get_loaded("m1")  # lanza un sondeo; aún sirve la vista vieja
    join_probes(svc)
    assert "m1" not in svc._degraded
    clock.t = 6.1
    with pytest.raises(ModelNotDeployed):
        svc.get_loaded("m1")  # ya ve el puntero nuevo: m1 dejó de estar activo


def test_healthy_path_is_unchanged_by_degraded_mode():
    svc, models, clock = make(ttl=1.0, stale=30.0)
    for _ in range(3):
        svc.get_loaded("m1")
    assert models.reads == 1 and not svc._degraded and not svc._probe_threads


def test_never_serves_a_never_active_model_even_when_degraded():
    models = BlockingModels()
    svc, _, clock = make(ttl=1.0, stale=30.0, models=models)
    with pytest.raises(ModelNotDeployed):
        svc.get_loaded("m2")
    models.down = True
    clock.t = 5.0
    with pytest.raises(ModelNotDeployed):
        svc.get_loaded("m2")  # la vista dice «no activo»: se respeta aunque meta esté caído
    join_probes(svc)
