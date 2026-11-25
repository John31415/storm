from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from storm.domain.model import Model


class ModelNotFound(Exception):
    """El modelo no existe, o no pertenece al nombre indicado."""


class ModelAlreadyExists(Exception):
    """Ya existe un modelo producido por ese job."""


class ModelRepository(ABC):
    @abstractmethod
    def create(
        self,
        name: str,
        job_id: str,
        artifact_path: str,
        metrics: dict[str, Any],
    ) -> Model:
        """Crea la siguiente versión de `name`, la activa y desactiva la anterior.

        Atómico. Lanza ModelAlreadyExists si `job_id` ya produjo un modelo.
        """

    @abstractmethod
    def get(self, model_id: str) -> Model | None: ...

    @abstractmethod
    def get_by_job_id(self, job_id: str) -> Model | None:
        """Modelo producido por ese job, si existe."""

    @abstractmethod
    def list(self) -> list[Model]:
        """Todos los modelos, del más antiguo al más reciente."""

    @abstractmethod
    def list_by_name(self, name: str) -> list[Model]:
        """Versiones de un nombre, de la 1 en adelante."""

    @abstractmethod
    def get_active(self, name: str) -> Model | None: ...

    @abstractmethod
    def set_active(self, name: str, model_id: str) -> Model:
        """Hace activo `model_id` y desactiva el anterior (rollback incluido).

        Lanza ModelNotFound si no existe o no pertenece a `name`.
        """
