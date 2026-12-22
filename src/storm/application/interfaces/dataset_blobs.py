from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path


class DatasetUploadFailed(Exception):
    """No se confirmó el número mínimo de réplicas del fichero del dataset."""


@dataclass(frozen=True)
class BlobRef:
    key: str
    checksum: str
    size: int
    replicas: tuple[str, ...]


class DatasetBlobStore(ABC):
    """Sube el fichero de un dataset a los `store` ANTES de registrarlo en `meta`.

    Un fallo a mitad deja blobs huérfanos que limpia el reconciliador de `meta` (10 min).
    """

    @abstractmethod
    def upload(self, dataset_id: str, source: Path) -> BlobRef:
        """Lanza DatasetUploadFailed si no se alcanzan las réplicas exigidas."""
