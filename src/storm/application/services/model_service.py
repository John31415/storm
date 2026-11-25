from __future__ import annotations

from storm.application.interfaces.model_repository import ModelRepository
from storm.domain.model import Model

from storm.application.interfaces.model_repository import (
    ModelNotFound,
    ModelRepository,
)


class ModelService:
    def __init__(self, models: ModelRepository) -> None:
        self._models = models

    def get(self, model_id: str) -> Model:
        model = self._models.get(model_id)
        if model is None:
            raise ModelNotFound(model_id)
        return model

    def list(self, name: str | None = None) -> list[Model]:
        if name is not None:
            return self._models.list_by_name(name)
        return self._models.list()
