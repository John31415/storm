"""Almacenes remotos sobre `store`: artefactos de modelos y blobs de datasets (API_REMOTA §4-§5).

El `api` NUNCA escribe artefactos de modelos (los escribe el worker); solo los lee, verificados
contra el checksum que `meta` registró en el commit. Los datasets sí los sube el `api`.
"""

from __future__ import annotations

import re
from pathlib import Path

from storm.application.interfaces.artifact_store import ArtifactNotFound, ArtifactStore
from storm.application.interfaces.dataset_blobs import (
    BlobRef,
    DatasetBlobStore,
    DatasetUploadFailed,
)
from storm.domain.model import ArtifactRef
from storm.infrastructure.cluster.replica_client import (
    BlobConflict,
    BlobUnavailable,
    InvalidBlobKey,
    ReplicaClient,
    ReplicasInsufficient,
)

_CHECKSUM = re.compile(r"^sha256:[0-9a-f]{64}$")


class RemoteArtifactStore(ArtifactStore):
    """Lee artefactos de cualquier réplica; caché local por contenido (nunca obsoleta)."""

    def __init__(self, replicas: ReplicaClient, cache_dir: Path | str) -> None:
        self._replicas = replicas
        self._cache = Path(cache_dir)

    def fetch(self, artifact: ArtifactRef) -> Path:
        if not _CHECKSUM.match(artifact.checksum or ""):
            # Sin checksum registrado no hay nada contra lo que verificar: no se carga.
            raise ArtifactNotFound(f"{artifact.key}: checksum registrado inválido")
        digest = artifact.checksum.removeprefix("sha256:")
        dst = self._cache / f"{digest}{Path(artifact.key).suffix}"
        try:
            self._replicas.get(artifact.key, artifact.checksum, artifact.replicas, dst)
        except (BlobUnavailable, InvalidBlobKey) as error:
            raise ArtifactNotFound(str(error)) from error
        return dst

    # El `api` no conoce el checksum a partir de una clave suelta ni escribe artefactos.
    def save(self, key: str, source_path: Path) -> str:
        raise NotImplementedError("el api no escribe artefactos de modelos: los sube el worker")

    def open_local(self, ref: str) -> Path:
        raise NotImplementedError("use fetch(ArtifactRef): hace falta el checksum registrado")

    def exists(self, ref: str) -> bool:
        raise NotImplementedError("use fetch(ArtifactRef)")


class ReplicaDatasetBlobStore(DatasetBlobStore):
    """Sube el fichero de un dataset a RF `store` bajo `datasets/{id}/data`."""

    def __init__(self, replicas: ReplicaClient) -> None:
        self._replicas = replicas

    def upload(self, dataset_id: str, source: Path) -> BlobRef:
        key = f"datasets/{dataset_id}/data"
        try:
            ref = self._replicas.put(key, source)
        except (ReplicasInsufficient, BlobConflict, InvalidBlobKey) as error:
            raise DatasetUploadFailed(str(error)) from error
        return BlobRef(key=ref.key, checksum=ref.checksum, size=ref.size, replicas=ref.replicas)
