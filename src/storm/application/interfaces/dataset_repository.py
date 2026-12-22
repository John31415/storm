from abc import ABC, abstractmethod

from storm.domain.dataset import Dataset


class DatasetAlreadyExists(Exception):
    """Ya existe un dataset con ese nombre (o ese id)."""


class DatasetRepository(ABC):
    @abstractmethod
    def add(self, dataset: Dataset) -> Dataset | None:
        """Persiste un dataset. Lanza DatasetAlreadyExists si hay conflicto."""

    @abstractmethod
    def get(self, dataset_id: str) -> Dataset | None: ...

    @abstractmethod
    def get_by_name(self, name: str) -> Dataset | None: ...

    @abstractmethod
    def list(self) -> list[Dataset]:
        """Devuelve todos los datasets, del más antiguo al más reciente."""
