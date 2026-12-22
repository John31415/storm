"""Política de lectura del puntero «modelo activo» (docs/API_REMOTA.md §6)."""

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
