from abc import ABC, abstractmethod


class ArtifactUnavailable(Exception):
    """El artefacto no existe o no se pudo cargar."""


class LoadedModel(ABC):
    """Modelo listo para inferir, independiente de scikit-learn."""

    @property
    @abstractmethod
    def features(self) -> list[str]: ...

    @abstractmethod
    def predict(self, values: dict[str, float]) -> float: ...


class ModelLoader(ABC):
    @abstractmethod
    def load(self, artifact_ref: str) -> LoadedModel:
        """Lanza ArtifactUnavailable si no se puede cargar."""
