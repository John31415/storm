from __future__ import annotations

from pathlib import Path

from storm.application.interfaces.dataset_repository import DatasetRepository
from storm.domain.dataset import Dataset, DatasetFormat


class DatasetNotFound(Exception):
    """No existe un dataset con ese id."""


class InvalidDatasetPath(ValueError):
    """La ruta está vacía, es absoluta o sale de la raíz de datasets."""


class DatasetFileNotFound(Exception):
    """La ruta no corresponde a un archivo regular existente."""


class UnsupportedDatasetFormat(ValueError):
    """La extensión del archivo no corresponde a un formato soportado."""


_FORMATS_BY_EXTENSION = {f".{fmt.value}": fmt for fmt in DatasetFormat}


class DatasetService:
    def __init__(
        self, repository: DatasetRepository, datasets_root: Path | str
    ) -> None:
        self._repository = repository
        self._root = Path(datasets_root).resolve()

    def register(self, name: str, path: str) -> Dataset:
        """Registra un archivo ya presente bajo la raíz de datasets.

        `path` es relativa a la raíz. Tamaño y formato se obtienen del archivo,
        no los declara el cliente. Propaga DatasetAlreadyExists si el nombre existe.
        """
        target = self._resolve(path)
        if not target.is_file():
            raise DatasetFileNotFound(path)

        try:
            fmt = _FORMATS_BY_EXTENSION[target.suffix.lower()]
        except KeyError:
            raise UnsupportedDatasetFormat(target.suffix) from None

        dataset = Dataset(
            name=name,
            path=target.relative_to(self._root).as_posix(),
            format=fmt,
            size_bytes=target.stat().st_size,
        )
        self._repository.add(dataset)
        return dataset

    def get(self, dataset_id: str) -> Dataset:
        dataset = self._repository.get(dataset_id)
        if dataset is None:
            raise DatasetNotFound(dataset_id)
        return dataset

    def list(self) -> list[Dataset]:
        return self._repository.list()

    def _resolve(self, path: str) -> Path:
        if not path or Path(path).is_absolute():
            raise InvalidDatasetPath(path)
        # resolve() sigue enlaces simbólicos: un enlace que apunte fuera queda rechazado.
        target = (self._root / path).resolve()
        if target == self._root or not target.is_relative_to(self._root):
            raise InvalidDatasetPath(path)
        return target
