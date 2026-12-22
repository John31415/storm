from __future__ import annotations

from dataclasses import dataclass

from storm.application.interfaces.job_repository import JobRepository
from storm.application.interfaces.model_repository import (
    ModelNotFound,
    ModelRepository,
)
from storm.domain.job import Algorithm
from storm.domain.model import Model


@dataclass(frozen=True)
class ModelView:
    """Un modelo junto con el algoritmo que lo produjo (None si no se encuentra su job)."""

    model: Model
    algorithm: Algorithm | None


class ModelService:
    def __init__(self, models: ModelRepository, jobs: JobRepository) -> None:
        self._models = models
        self._jobs = jobs

    def get(self, model_id: str) -> ModelView:
        model = self._models.get(model_id)
        if model is None:
            raise ModelNotFound(model_id)
        return self.describe(model)

    def list(self, name: str | None = None) -> list[ModelView]:
        models = (
            self._models.list_by_name(name) if name is not None else self._models.list()
        )
        return [self.describe(model) for model in models]

    def describe(self, model: Model) -> ModelView:
        # `meta` ya devuelve el algoritmo: evita una lectura por modelo (N+1 con ReadIndex).
        if model.algorithm is not None:
            try:
                return ModelView(model=model, algorithm=Algorithm(model.algorithm))
            except ValueError:
                pass
        job = self._jobs.get(model.job_id)
        return ModelView(model=model, algorithm=job.algorithm if job else None)
