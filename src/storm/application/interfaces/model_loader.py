from __future__ import annotations
from abc import ABC, abstractmethod

from storm.domain.model import ArtifactRef


class ArtifactUnavailable(Exception):
    """El artefacto no existe o no se pudo cargar."""


class LoadedModel(ABC):
    """Modelo listo para inferir, independiente de scikit-learn."""

    @property
    @abstractmethod
    def features(self) -> list[str]: ...

    @property
    @abstractmethod
    def numeric(self) -> bool:
        """True si las features son números; False si son texto."""

    @abstractmethod
    def predict(self, values: dict[str, float | str]) -> float | int | str: ...


class ModelLoader(ABC):
    @abstractmethod
    def load(self, artifact_ref: str | ArtifactRef) -> LoadedModel:
        """Lanza ArtifactUnavailable si no se puede cargar."""
