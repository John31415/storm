from abc import ABC, abstractmethod
from pathlib import Path


class ArtifactAlreadyExists(Exception):
    """Ya existe un artefacto con esa clave. Los artefactos son inmutables."""


class ArtifactNotFound(Exception):
    """No existe un artefacto con esa clave."""


class InvalidArtifactKey(ValueError):
    """La clave está vacía, es absoluta o intenta salir de la raíz."""


class ArtifactStore(ABC):
    """Almacén de artefactos inmutables, independiente de ML."""

    @abstractmethod
    def save(self, key: str, source_path: Path) -> str:
        """Copia un archivo local al almacén de forma atómica y sin sobrescribir.

        Devuelve la referencia (por ahora, la propia clave).
        Lanza ArtifactAlreadyExists si la clave ya existe.
        """

    @abstractmethod
    def open_local(self, ref: str) -> Path:
        """Devuelve una ruta local desde la que leer el artefacto.

        Lanza ArtifactNotFound si no existe.
        """

    @abstractmethod
    def exists(self, ref: str) -> bool: ...
