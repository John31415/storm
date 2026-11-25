from __future__ import annotations

from threading import Lock

from storm.application.interfaces.model_loader import LoadedModel, ModelLoader
from storm.application.interfaces.model_repository import ModelNotFound, ModelRepository
from storm.domain.model import Model


class ModelNotDeployed(Exception):
    """El modelo existe pero no es la versión activa (desplegada)."""


class DeploymentService:
    def __init__(self, models: ModelRepository, loader: ModelLoader) -> None:
        self._models = models
        self._loader = loader
        self._cache: dict[str, LoadedModel] = {}
        self._lock = Lock()

    def deploy(self, model_id: str) -> Model:
        model = self._models.get(model_id)
        if model is None:
            raise ModelNotFound(model_id)
        # Cargar ANTES de activar: si el artefacto falla, el activo no cambia.
        loaded = self._loader.load(model.artifact_path)
        active = self._models.set_active(model.name, model.id)
        with self._lock:
            for version in self._models.list_by_name(model.name):
                self._cache.pop(version.id, None)
            self._cache[model.id] = loaded
        return active

    def get_loaded(self, model_id: str) -> tuple[Model, LoadedModel]:
        """Devuelve el modelo activo y su versión cargada (la carga si no está en caché)."""
        model = self._models.get(model_id)
        if model is None:
            raise ModelNotFound(model_id)
        if not model.is_active:
            raise ModelNotDeployed(model_id)
        with self._lock:
            loaded = self._cache.get(model.id)
        if loaded is None:
            loaded = self._loader.load(model.artifact_path)
            with self._lock:
                self._cache[model.id] = loaded
        return model, loaded
