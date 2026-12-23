from __future__ import annotations

import json
import logging
import time
from threading import Lock, Thread
from typing import Callable

from storm.application.interfaces.cluster import ClusterUnavailable
from storm.application.interfaces.model_loader import LoadedModel, ModelLoader
from storm.application.interfaces.model_repository import ModelNotFound, ModelRepository
from storm.domain.model import Model

_log = logging.getLogger("storm.deployment")


class ModelNotDeployed(Exception):
    """El modelo existe pero no es la versión activa (desplegada)."""


class DeploymentService:
    """Despliegue y lectura del puntero «modelo activo» (docs/API_REMOTA.md §6).

    El artefacto es inmutable y verificado por hash: `_cache` (modelos cargados) nunca está
    obsoleto. Lo único que puede estarlo es el PUNTERO (`Model.is_active`), que viene de
    `meta`. Política, por `model_id`:

      - vista con edad <= `active_ttl_s`  -> se usa sin consultar `meta`;
      - si no, se lee de `meta` (ReadIndex en Go);
      - si `meta` falla y la vista vieja tiene edad <= `stale_max_s` -> se sirve la vieja;
      - si no, se propaga ClusterUnavailable.

    Modo degradado (cambio POSTERIOR a la medida A7: cada petición esperaba el plazo completo de 5 s de
    `MetaClient` antes de caer a la vista vieja): cuando un refresco falla, el modelo pasa a «degradado».
    Mientras lo esté, ninguna petición espera a `meta`: se sirve la vista vieja si su edad <= `stale_max_s`
    o se falla al instante con ClusterUnavailable; un único hilo de fondo sondea a `meta` y, si responde,
    refresca la vista y sale del modo degradado. Coste declarado: la PRIMERA petición que descubre el corte
    espera todavía el plazo de `meta` (una por modelo y proceso).

    `deploy` actualiza la vista local (read-your-writes en el mismo nodo). Con
    `active_ttl_s=0` cada petición lee de `meta` (opción linealizable); el stale-if-error
    depende solo de `stale_max_s` (0 lo desactiva).
    Garantía: nunca se sirve un modelo que no haya sido activo; la obsolescencia está acotada
    por `active_ttl_s` en operación normal y por `stale_max_s` si `meta` no responde.
    """

    def __init__(
        self,
        models: ModelRepository,
        loader: ModelLoader,
        *,
        active_ttl_s: float = 0.0,
        stale_max_s: float = 0.0,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        if active_ttl_s < 0 or stale_max_s < 0:
            raise ValueError("active_ttl_s y stale_max_s no pueden ser negativos")
        self._models = models
        self._loader = loader
        self._ttl = active_ttl_s
        self._stale_max = stale_max_s
        self._now = monotonic
        self._cache: dict[str, LoadedModel] = {}
        self._views: dict[str, tuple[Model, float]] = {}
        self._degraded: set[str] = set()
        self._probing: set[str] = set()
        self._probe_threads: dict[str, Thread] = {}
        self._lock = Lock()

    def deploy(self, model_id: str) -> Model:
        model = self._models.get(model_id)
        if model is None:
            raise ModelNotFound(model_id)
        # Cargar ANTES de activar: si el artefacto falla, el activo no cambia (A3).
        loaded = self._loader.load(model.artifact or model.artifact_path)
        active = self._models.set_active(model.name, model.id)
        versions = self._models.list_by_name(model.name)  # lectura de red: fuera del cerrojo
        now = self._now()
        with self._lock:
            for version in versions:
                self._cache.pop(version.id, None)
                self._views.pop(version.id, None)
            self._cache[model.id] = loaded
            self._views[model.id] = (active, now)
        return active

    def get_loaded(self, model_id: str) -> tuple[Model, LoadedModel]:
        """Devuelve el modelo activo y su versión cargada (la carga si no está en caché)."""
        model = self._current(model_id)
        if not model.is_active:
            raise ModelNotDeployed(model_id)
        with self._lock:
            loaded = self._cache.get(model.id)
        if loaded is None:
            loaded = self._loader.load(model.artifact or model.artifact_path)
            with self._lock:
                self._cache[model.id] = loaded
        return model, loaded

    def _current(self, model_id: str) -> Model:
        now = self._now()
        with self._lock:
            entry = self._views.get(model_id)
            degraded = model_id in self._degraded
        if entry is not None and self._ttl > 0 and now - entry[1] <= self._ttl:
            return entry[0]
        if degraded:
            self._probe_in_background(model_id)
            if entry is not None and now - entry[1] <= self._stale_max:
                self._log_stale(model_id, now - entry[1])
                return entry[0]
            raise ClusterUnavailable("meta no disponible (modo degradado; se sondea en segundo plano)")
        try:
            model = self._models.get(model_id)
        except ClusterUnavailable:
            with self._lock:
                self._degraded.add(model_id)
            if entry is not None and now - entry[1] <= self._stale_max:
                self._log_stale(model_id, now - entry[1])
                return entry[0]
            raise
        if model is None:
            with self._lock:
                self._views.pop(model_id, None)
            raise ModelNotFound(model_id)
        if self._ttl > 0 or self._stale_max > 0:
            with self._lock:
                self._views[model_id] = (model, self._now())
        return model

    def _log_stale(self, model_id: str, age_s: float) -> None:
        _log.warning(json.dumps({"event": "active_pointer_stale_served", "model_id": model_id,
                                 "age_ms": round(age_s * 1000)}))

    def _probe_in_background(self, model_id: str) -> None:
        """Un solo sondeo en vuelo por modelo; nunca bloquea a quien lo pide."""
        with self._lock:
            if model_id in self._probing:
                return
            self._probing.add(model_id)
            thread = Thread(target=self._probe_run, args=(model_id,), daemon=True, name="pointer-probe")
            self._probe_threads[model_id] = thread
        thread.start()

    def _probe_run(self, model_id: str) -> None:
        model = None
        try:
            model = self._models.get(model_id)
        except ClusterUnavailable:
            return  # sigue degradado; el siguiente sondeo lo lanzará la próxima petición
        except Exception:  # noqa: BLE001 - un sondeo fallido nunca debe tumbar el servicio
            _log.exception("pointer probe failed")
            return
        finally:
            with self._lock:
                self._probing.discard(model_id)
        with self._lock:
            if model is None:
                self._views.pop(model_id, None)
            else:
                self._views[model_id] = (model, self._now())
            self._degraded.discard(model_id)
