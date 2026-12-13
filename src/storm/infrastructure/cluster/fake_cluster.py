"""Clúster simulado en memoria con la semántica atómica que tendrá `meta`.

Implementa los puertos de `ClusterPorts` y, además, el lado «worker -> meta»
del PROTOCOLO §5 (assign, report_started, report_commit, report_failed), de
modo que los tests pueden mover un job como lo haría un worker real.

Lo que SÍ simula (invariantes que `meta` debe sostener):
  - un modelo por job_id; versión max+1 por nombre; un solo activo por nombre;
  - commit = {job SUCCEEDED + modelo creado} en una sola operación;
  - fencing: un `attempt` que no es el actual se rechaza (StaleAttempt);
  - commit idempotente por (job_id, attempt, artifact_key);
  - compare-and-set de estado en update_if_status.
Lo que NO simula: replicación, fallos de líder, latencia ni pérdida de mensajes.
"""

from __future__ import annotations

import copy
import tempfile
import threading
from datetime import datetime
from typing import Any

from storm.application.interfaces.artifact_store import ArtifactStore
from storm.application.interfaces.cluster import ClusterPorts, ClusterUnavailable
from storm.application.interfaces.dataset_repository import (
    DatasetAlreadyExists,
    DatasetRepository,
)
from storm.application.interfaces.job_repository import (
    JobAlreadyExists,
    JobRepository,
)
from storm.application.interfaces.model_repository import (
    ModelAlreadyExists,
    ModelNotFound,
    ModelRepository,
)
from storm.application.interfaces.worker_directory import WorkerDirectory
from storm.domain.dataset import Dataset
from storm.domain.job import Job, JobErrorCode, JobStatus
from storm.domain.model import Model
from storm.domain.worker import WorkerInfo, WorkerStatus


class UnknownJob(KeyError):
    """El job no existe en el clúster."""


class StaleAttempt(Exception):
    """El attempt informado no es el actual del job (fencing)."""


class JobAlreadyTerminal(Exception):
    """El job ya terminó con un resultado distinto del informado."""


def _copy(value):
    return copy.deepcopy(value)


class FakeCluster:
    def __init__(self, artifacts: ArtifactStore | None = None) -> None:
        self._lock = threading.RLock()
        self._seq = 0
        self._order: dict[str, int] = {}
        self._jobs: dict[str, Job] = {}
        self._models: dict[str, Model] = {}
        self._datasets: dict[str, Dataset] = {}
        self._workers = [
            WorkerInfo("w1", WorkerStatus.ALIVE, 2.0),
            WorkerInfo("w1", WorkerStatus.DEAD, 0.0),
        ]
        self.available = True  # False => add() lanza ClusterUnavailable
        if artifacts is None:
            from storm.infrastructure.storage.filesystem_artifact_store import (
                FilesystemArtifactStore,
            )

            artifacts = FilesystemArtifactStore(tempfile.mkdtemp(prefix="storm-fake-"))
        self.artifacts: ArtifactStore = artifacts
        self.jobs: JobRepository = _Jobs(self)
        self.models: ModelRepository = _Models(self)
        self.datasets: DatasetRepository = _Datasets(self)
        self.workers: WorkerDirectory = _Workers(self)

    def ports(self) -> ClusterPorts:
        return ClusterPorts(
            datasets=self.datasets,
            jobs=self.jobs,
            models=self.models,
            artifacts=self.artifacts,
            workers=self.workers,
        )

    def set_workers(self, workers: list[WorkerInfo]) -> None:
        self._workers = list(workers)

    # --- interno ----------------------------------------------------------

    def _register(self, entity_id: str) -> None:
        self._seq += 1
        self._order[entity_id] = self._seq

    def _sorted(self, items):
        return sorted(items, key=lambda e: (e.created_at, self._order[e.id]))

    def _job(self, job_id: str) -> Job:
        try:
            return self._jobs[job_id]
        except KeyError:
            raise UnknownJob(job_id) from None

    def _check_attempt(self, job: Job, attempt: int) -> None:
        if attempt < 1 or attempt != job.attempt:
            raise StaleAttempt(f"{job.id}: attempt {attempt}, actual {job.attempt}")

    def _create_model(self, name, job_id, artifact_path, metrics) -> Model:
        if any(m.job_id == job_id for m in self._models.values()):
            raise ModelAlreadyExists(job_id)
        same_name = [m for m in self._models.values() if m.name == name]
        for m in same_name:
            if m.is_active:
                self._models[m.id] = m.deactivate()
        model = Model(
            name=name,
            version=max((m.version for m in same_name), default=0) + 1,
            job_id=job_id,
            artifact_path=artifact_path,
            metrics=_copy(metrics),
            is_active=True,
        )
        self._models[model.id] = model
        self._register(model.id)
        return model

    # --- protocolo worker -> meta (PROTOCOLO §5) --------------------------

    def assign(
        self, job_id: str, worker: str = "w1", from_attempt: int | None = None
    ) -> Job:
        with self._lock:
            job = self._job(job_id)
            if from_attempt is not None and job.status in (
                JobStatus.PENDING,
                JobStatus.RUNNING,
            ):
                if job.attempt == from_attempt + 1 and job.worker == worker:
                    return _copy(job)  # reintento de esta misma asignación
                if job.attempt != from_attempt:
                    raise StaleAttempt(
                        f"{job_id}: from_attempt {from_attempt}, actual {job.attempt}"
                    )
            assigned = job.assign(worker)
            self._jobs[job_id] = assigned
            return _copy(assigned)

    def report_started(
        self, job_id: str, attempt: int, at: datetime | None = None
    ) -> Job:
        with self._lock:
            job = self._job(job_id)
            self._check_attempt(job, attempt)
            if job.status == JobStatus.RUNNING:
                return _copy(job)  # no-op: p. ej. reasignación de un job ya RUNNING
            if job.status != JobStatus.PENDING:
                raise JobAlreadyTerminal(job_id)
            self._jobs[job_id] = job.start(at)
            return _copy(self._jobs[job_id])

    def report_commit(
        self,
        job_id: str,
        attempt: int,
        artifact_key: str,
        metrics: dict[str, Any],
        at: datetime | None = None,
    ) -> Job:
        with self._lock:
            job = self._job(job_id)
            self._check_attempt(job, attempt)
            if job.status == JobStatus.SUCCEEDED:
                existing = self._model_of(job_id)
                if existing is not None and existing.artifact_path == artifact_key:
                    return _copy(job)  # idempotente
                raise JobAlreadyTerminal(job_id)
            if job.status == JobStatus.FAILED:
                raise JobAlreadyTerminal(job_id)
            job.succeed("-", metrics, at)  # valida la transición antes de tocar nada
            dataset = self._datasets[job.dataset_id]
            name = f"{dataset.name}-{job.algorithm.value}"
            model = self._create_model(name, job_id, artifact_key, metrics)
            done = job.succeed(model.id, _copy(metrics), at)
            self._jobs[job_id] = done
            return _copy(done)

    def report_failed(
        self,
        job_id: str,
        attempt: int,
        error: str,
        error_code: JobErrorCode,
        at: datetime | None = None,
    ) -> Job:
        with self._lock:
            job = self._job(job_id)
            self._check_attempt(job, attempt)
            if job.status == JobStatus.FAILED and job.error_code == error_code:
                return _copy(job)  # idempotente
            if job.status in (JobStatus.SUCCEEDED, JobStatus.FAILED):
                raise JobAlreadyTerminal(job_id)
            failed = job.fail(error, at, error_code)
            self._jobs[job_id] = failed
            return _copy(failed)

    def _model_of(self, job_id: str) -> Model | None:
        return next((m for m in self._models.values() if m.job_id == job_id), None)

    # --- atajos para tests ------------------------------------------------

    def run(self, job_id: str, worker: str = "w1") -> Job:
        """Asigna (si hace falta) y marca el job RUNNING."""
        with self._lock:
            if self._job(job_id).attempt == 0:
                self.assign(job_id, worker)
            return self.report_started(job_id, self._job(job_id).attempt)

    def finish(
        self,
        job_id: str,
        key: str = "models/x/model.joblib",
        r2: float = 0.8,
        worker: str = "w1",
    ) -> Job:
        job = self.run(job_id, worker)
        return self.report_commit(job_id, job.attempt, key, {"r2": r2})

    def fail(
        self,
        job_id: str,
        message: str = "boom",
        error_code: JobErrorCode = JobErrorCode.TRAINING_ERROR,
        worker: str = "w1",
    ) -> Job:
        job = self.run(job_id, worker)
        return self.report_failed(job_id, job.attempt, message, error_code)


class _Jobs(JobRepository):
    def __init__(self, cluster: FakeCluster) -> None:
        self._c = cluster

    def add(self, job: Job) -> None:
        if not self._c.available:
            raise ClusterUnavailable("sin quórum (simulado)")
        with self._c._lock:
            existing = self._c._jobs.get(job.id)
            if existing is not None:
                same = (existing.dataset_id, existing.algorithm, existing.params) == (
                    job.dataset_id,
                    job.algorithm,
                    job.params,
                )
                if same:
                    return  # mismo id y cuerpo: el mismo job
                raise JobAlreadyExists(job.id)  # job_id_conflict
            self._c._jobs[job.id] = _copy(job)
            self._c._register(job.id)

    def get(self, job_id: str) -> Job | None:
        with self._c._lock:
            job = self._c._jobs.get(job_id)
            return _copy(job) if job else None

    def list(self) -> list[Job]:
        with self._c._lock:
            return [_copy(j) for j in self._c._sorted(self._c._jobs.values())]

    def update_if_status(self, job: Job, expected_status: JobStatus) -> bool:
        with self._c._lock:
            current = self._c._jobs.get(job.id)
            if current is None or current.status != expected_status:
                return False
            self._c._jobs[job.id] = _copy(job)
            return True


class _Models(ModelRepository):
    def __init__(self, cluster: FakeCluster) -> None:
        self._c = cluster

    def create(self, name, job_id, artifact_path, metrics) -> Model:
        with self._c._lock:
            return _copy(self._c._create_model(name, job_id, artifact_path, metrics))

    def get(self, model_id: str) -> Model | None:
        with self._c._lock:
            model = self._c._models.get(model_id)
            return _copy(model) if model else None

    def get_by_job_id(self, job_id: str) -> Model | None:
        with self._c._lock:
            model = self._c._model_of(job_id)
            return _copy(model) if model else None

    def list(self) -> list[Model]:
        with self._c._lock:
            return [_copy(m) for m in self._c._sorted(self._c._models.values())]

    def list_by_name(self, name: str) -> list[Model]:
        with self._c._lock:
            same = [m for m in self._c._models.values() if m.name == name]
            return [_copy(m) for m in sorted(same, key=lambda m: m.version)]

    def get_active(self, name: str) -> Model | None:
        with self._c._lock:
            for m in self._c._models.values():
                if m.name == name and m.is_active:
                    return _copy(m)
            return None

    def set_active(self, name: str, model_id: str) -> Model:
        with self._c._lock:
            target = self._c._models.get(model_id)
            if target is None or target.name != name:
                raise ModelNotFound(model_id)
            for m in list(self._c._models.values()):
                if m.name == name and m.is_active:
                    self._c._models[m.id] = m.deactivate()
            self._c._models[model_id] = target.activate()
            return _copy(self._c._models[model_id])


class _Datasets(DatasetRepository):
    def __init__(self, cluster: FakeCluster) -> None:
        self._c = cluster

    def add(self, dataset: Dataset) -> None:
        with self._c._lock:
            prev = self._c._datasets.get(dataset.id)
            if prev is not None and (
                prev.name, prev.path, prev.format, prev.size_bytes
            ) == (dataset.name, dataset.path, dataset.format, dataset.size_bytes):
                return  # mismo id y cuerpo: el mismo dataset
            taken = dataset.id in self._c._datasets or any(
                d.name == dataset.name for d in self._c._datasets.values()
            )
            if taken:
                raise DatasetAlreadyExists(dataset.name)
            self._c._datasets[dataset.id] = _copy(dataset)
            self._c._register(dataset.id)

    def get(self, dataset_id: str) -> Dataset | None:
        with self._c._lock:
            d = self._c._datasets.get(dataset_id)
            return _copy(d) if d else None

    def get_by_name(self, name: str) -> Dataset | None:
        with self._c._lock:
            for d in self._c._datasets.values():
                if d.name == name:
                    return _copy(d)
            return None

    def list(self) -> list[Dataset]:
        with self._c._lock:
            return [_copy(d) for d in self._c._sorted(self._c._datasets.values())]


class _Workers(WorkerDirectory):
    def __init__(self, cluster: FakeCluster) -> None:
        self._c = cluster

    def list_workers(self) -> list[WorkerInfo]:
        return list(self._c._workers)
