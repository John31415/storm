from __future__ import annotations

from pathlib import Path
from uuid import uuid4

from storm.application.interfaces.dataset_blobs import DatasetBlobStore
from storm.application.interfaces.dataset_repository import (
    DatasetAlreadyExists,
    DatasetRepository,
)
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
        self,
        repository: DatasetRepository,
        datasets_root: Path | str,
        blobs: DatasetBlobStore | None = None,
    ) -> None:
        self._repository = repository
        self._root = Path(datasets_root).resolve()
        # Con `blobs`, el fichero se sube a RF `store` antes de registrar (API_REMOTA §4).
        self._blobs = blobs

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

        relative = target.relative_to(self._root).as_posix()
        if self._blobs is None:
            dataset = Dataset(
                name=name,
                path=relative,
                format=fmt,
                size_bytes=target.stat().st_size,
            )
        else:
            # Pre-chequeo del nombre: evita subir el fichero para recibir un 409. Es solo
            # una optimización; la unicidad la decide `meta` (un blob subido de más es
            # un huérfano que limpia el reconciliador).
            if self._repository.get_by_name(name) is not None:
                raise DatasetAlreadyExists(name)
            dataset_id = str(uuid4())  # antes de subir: clave del blob y del registro
            blob = self._blobs.upload(dataset_id, target)  # DatasetUploadFailed
            dataset = Dataset(
                id=dataset_id,
                name=name,
                path=relative,
                format=fmt,
                size_bytes=blob.size,
                checksum=blob.checksum,
                blob_key=blob.key,
                replicas=blob.replicas,
            )
        stored = self._repository.add(dataset)
        return stored if stored is not None else dataset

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
