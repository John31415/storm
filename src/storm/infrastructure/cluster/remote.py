"""Repositorios remotos: los puertos de la API sobre `meta` (docs/API_REMOTA.md §3).

`meta` es la ÚNICA fuente de verdad: aquí no hay caché ni estado. Lo que `meta` no permite a
un cliente (crear modelos, cambiar el estado de un job) lanza NotSupportedByCluster en vez
de simularlo: un puerto que miente es peor que un método que falta.
"""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any

from storm.application.interfaces.cluster import ClusterUnavailable
from storm.application.interfaces.dataset_repository import (
    DatasetAlreadyExists,
    DatasetRepository,
)
from storm.application.interfaces.job_repository import (
    JobAlreadyExists,
    JobRepository,
)
from storm.application.interfaces.model_repository import (
    ModelNotFound,
    ModelRepository,
)
from storm.application.interfaces.worker_directory import WorkerDirectory
from storm.domain.dataset import Dataset, DatasetFormat
from storm.domain.job import Algorithm, Job, JobErrorCode, JobStatus
from storm.domain.model import ArtifactRef, Model
from storm.domain.worker import WorkerInfo, WorkerStatus
from storm.infrastructure.cluster.meta_client import MetaClient, MetaError


class NotSupportedByCluster(NotImplementedError):
    """Operación que `meta` no ofrece a un cliente (la gobierna el clúster)."""


class ClusterRejected(ClusterUnavailable):
    """`meta` rechazó de forma definitiva y sin crear nada (p. ej. `queue_full`)."""

    def __init__(self, code: str, detail: str) -> None:
        super().__init__(f"{code}: {detail}")
        self.code = code


class UnexpectedClusterError(RuntimeError):
    """Un 4xx que el cliente no sabe traducir: indica un defecto de la API, no del usuario."""


# Go serializa time.Time con hasta 9 decimales (RFC 3339 Nano); Python admite 6.
_FRACTION = re.compile(r"(\.\d{6})\d+")


def parse_time(value: str | None) -> datetime | None:
    if not value:
        return None
    return datetime.fromisoformat(_FRACTION.sub(r"\1", value))


def _job(d: dict[str, Any]) -> Job:
    return Job(
        id=d["id"],
        dataset_id=d["dataset_id"],
        algorithm=Algorithm(d["algorithm"]),
        params=d.get("params") or {},
        status=JobStatus(d["status"]),
        created_at=parse_time(d["created_at"]),  # type: ignore[arg-type]
        started_at=parse_time(d.get("started_at")),
        finished_at=parse_time(d.get("finished_at")),
        error=d.get("error"),
        metrics=d.get("metrics"),
        model_id=d.get("model_id"),
        attempt=d.get("attempt", 0),
        worker=d.get("worker"),
        error_code=JobErrorCode(d["error_code"]) if d.get("error_code") else None,
    )


def _artifact(d: dict[str, Any] | None) -> ArtifactRef | None:
    if not d or not d.get("key"):
        return None
    return ArtifactRef(
        key=d["key"],
        checksum=d.get("checksum", ""),
        size=int(d.get("size", 0)),
        replicas=tuple(d.get("replicas") or ()),
    )


def _model(d: dict[str, Any]) -> Model:
    return Model(
        id=d["id"],
        name=d["name"],
        version=d["version"],
        job_id=d["job_id"],
        artifact_path=d["artifact_path"],
        metrics=d.get("metrics") or {},
        created_at=parse_time(d["created_at"]),  # type: ignore[arg-type]
        is_active=bool(d.get("is_active")),
        algorithm=d.get("algorithm"),
        artifact=_artifact(d.get("artifact")),
    )


def _dataset(d: dict[str, Any]) -> Dataset:
    return Dataset(
        id=d["id"],
        name=d["name"],
        path=d["path"],
        format=DatasetFormat(d["format"]),
        size_bytes=d["size_bytes"],
        created_at=parse_time(d["created_at"]),  # type: ignore[arg-type]
        checksum=d.get("checksum") or None,
        blob_key=d.get("blob_key") or None,
        replicas=tuple(d.get("replicas") or ()),
    )


def _oldest_first(items: list, key_extra: str = "id") -> list:
    return sorted(items, key=lambda e: (e.created_at, getattr(e, key_extra)))


def _unexpected(error: MetaError) -> UnexpectedClusterError:
    return UnexpectedClusterError(f"meta respondió {error.status} {error.code}: {error.detail}")


class RemoteJobRepository(JobRepository):
    def __init__(self, meta: MetaClient) -> None:
        self._meta = meta

    def add(self, job: Job) -> Job | None:
        body = {
            "id": job.id,
            "dataset_id": job.dataset_id,
            "algorithm": job.algorithm.value,
            "params": job.params,
        }
        try:
            # 201 = creado; 200 = ya existía con el mismo cuerpo (reintento idempotente).
            _, data = self._meta.post("/v1/jobs", body)
        except MetaError as error:
            if error.code == "job_id_conflict":
                raise JobAlreadyExists(job.id) from error
            if error.code == "queue_full":
                raise ClusterRejected(error.code, error.detail) from error
            raise _unexpected(error) from error
        return _job(data)

    def get(self, job_id: str) -> Job | None:
        try:
            _, data = self._meta.get(f"/v1/jobs/{self._meta.q(job_id)}")
        except MetaError as error:
            if error.code == "job_not_found":
                return None
            raise _unexpected(error) from error
        return _job(data)

    def list(self) -> list[Job]:
        _, data = self._meta.get("/v1/jobs")
        return _oldest_first([_job(d) for d in data or []])

    def update_if_status(self, job: Job, expected_status: JobStatus) -> bool:
        raise NotSupportedByCluster("las transiciones de un job las gobierna `meta`")


class RemoteModelRepository(ModelRepository):
    def __init__(self, meta: MetaClient) -> None:
        self._meta = meta

    def create(self, name, job_id, artifact_path, metrics) -> Model:
        raise NotSupportedByCluster("el modelo lo crea `meta` dentro del commit del job")

    def get(self, model_id: str) -> Model | None:
        try:
            _, data = self._meta.get(f"/v1/models/{self._meta.q(model_id)}")
        except MetaError as error:
            if error.code == "model_not_found":
                return None
            raise _unexpected(error) from error
        return _model(data)

    def get_by_job_id(self, job_id: str) -> Model | None:
        _, data = self._meta.get("/v1/models")
        return next((m for m in map(_model, data or []) if m.job_id == job_id), None)

    def list(self) -> list[Model]:
        _, data = self._meta.get("/v1/models")
        return _oldest_first([_model(d) for d in data or []])

    def list_by_name(self, name: str) -> list[Model]:
        _, data = self._meta.get(f"/v1/models?name={self._meta.q(name)}")
        return sorted((_model(d) for d in data or []), key=lambda m: m.version)

    def get_active(self, name: str) -> Model | None:
        return next((m for m in self.list_by_name(name) if m.is_active), None)

    def set_active(self, name: str, model_id: str) -> Model:
        # El nombre de un modelo es inmutable: comprobar la pertenencia ANTES de activar
        # evita activar un modelo ajeno y fallar después.
        current = self.get(model_id)
        if current is None or current.name != name:
            raise ModelNotFound(model_id)
        try:
            _, data = self._meta.post(f"/v1/models/{self._meta.q(model_id)}/activate")
        except MetaError as error:
            if error.code == "model_not_found":
                raise ModelNotFound(model_id) from error
            raise _unexpected(error) from error
        return _model(data)


class RemoteDatasetRepository(DatasetRepository):
    def __init__(self, meta: MetaClient) -> None:
        self._meta = meta

    def add(self, dataset: Dataset) -> Dataset | None:
        body: dict[str, Any] = {
            "id": dataset.id,
            "name": dataset.name,
            "path": dataset.path,
            "format": dataset.format.value,
            "size_bytes": dataset.size_bytes,
        }
        if dataset.blob_key:
            body.update(
                checksum=dataset.checksum or "",
                blob_key=dataset.blob_key,
                replicas=list(dataset.replicas),
            )
        try:
            _, data = self._meta.post("/v1/datasets", body)
        except MetaError as error:
            if error.code == "dataset_already_exists":
                raise DatasetAlreadyExists(dataset.name) from error
            raise _unexpected(error) from error
        return _dataset(data)

    def get(self, dataset_id: str) -> Dataset | None:
        try:
            _, data = self._meta.get(f"/v1/datasets/{self._meta.q(dataset_id)}")
        except MetaError as error:
            if error.code == "dataset_not_found":
                return None
            raise _unexpected(error) from error
        return _dataset(data)

    def get_by_name(self, name: str) -> Dataset | None:
        return next((d for d in self.list() if d.name == name), None)

    def list(self) -> list[Dataset]:
        _, data = self._meta.get("/v1/datasets")
        return _oldest_first([_dataset(d) for d in data or []])


class RemoteWorkerDirectory(WorkerDirectory):
    def __init__(self, meta: MetaClient) -> None:
        self._meta = meta

    def list_workers(self) -> list[WorkerInfo]:
        _, data = self._meta.get("/v1/workers")
        return [
            WorkerInfo(w["hostname"], WorkerStatus(w["status"]), float(w["cpus_total"]))
            for w in data or []
        ]
