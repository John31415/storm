from __future__ import annotations

from typing import Any
from uuid import UUID, uuid5

from storm.application.interfaces.cluster import ClusterUnavailable
from storm.application.interfaces.job_repository import JobAlreadyExists, JobRepository
from storm.application.services.dataset_service import DatasetService
from storm.domain.job import Algorithm, Job
from storm.domain.job_params import InvalidParams, validate_params

AVAILABLE_ALGORITHMS = {
    Algorithm.LINEAR_REGRESSION,
    Algorithm.TFIDF_LOGREG,
    Algorithm.KMEANS,
    Algorithm.MLP,
}
REQUIRES_TARGET = {
    Algorithm.LINEAR_REGRESSION,
    Algorithm.TFIDF_LOGREG,
    Algorithm.MLP,
}


# Espacio de nombres fijo: el mismo `Idempotency-Key` produce el mismo job_id en cualquier nodo.
_IDEMPOTENCY_NS = UUID("5a7f2b0c-3d6e-4f1a-9b8c-0d1e2f3a4b5c")
_MAX_KEY = 200


class IdempotencyKeyConflict(Exception):
    """La misma `Idempotency-Key` se usó antes con un cuerpo distinto."""


class JobNotFound(Exception):
    """No existe un job con ese id."""


class AlgorithmNotAvailable(ValueError):
    """El algoritmo no existe o aún no tiene tarea de entrenamiento."""


class InvalidJobParams(ValueError):
    """Los parámetros del job no son válidos."""


class SubmissionFailed(Exception):
    """El clúster no aceptó el job. No se creó ningún job."""

    def __init__(self, message: str, job_id: str) -> None:
        super().__init__(message)
        self.job_id = job_id


class JobService:
    """Valida y crea jobs; los lee tal cual están. No avanza su estado.

    Las transiciones PENDING -> RUNNING -> SUCCEEDED|FAILED las gobierna el
    clúster (`meta`) a partir de eventos de los workers. Una sola fuente de verdad.
    """

    def __init__(self, jobs: JobRepository, datasets: DatasetService) -> None:
        self._jobs = jobs
        self._datasets = datasets

    def create_job(
        self,
        dataset_id: str,
        algorithm: str,
        target: str | None = None,
        params: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> Job:
        key = None
        if idempotency_key is not None:
            key = idempotency_key.strip()
            if not key or len(key) > _MAX_KEY:
                raise InvalidJobParams(f"Idempotency-Key inválida (1 a {_MAX_KEY} caracteres)")
        dataset = self._datasets.get(dataset_id)  # DatasetNotFound

        try:
            chosen = Algorithm(algorithm)
        except ValueError:
            raise AlgorithmNotAvailable(algorithm) from None
        if chosen not in AVAILABLE_ALGORITHMS:
            raise AlgorithmNotAvailable(algorithm)
        if chosen in REQUIRES_TARGET:
            if not target or not target.strip():
                raise InvalidJobParams("este algoritmo requiere target")
        elif target is not None:
            raise InvalidJobParams("este algoritmo no usa target")
        extra = dict(params or {})
        if "target" in extra:
            raise InvalidJobParams("target se indica aparte, no dentro de params")
        try:
            validate_params(chosen, extra)
        except InvalidParams as error:
            raise InvalidJobParams(str(error)) from None
        stored_params = {**extra}
        if target is not None:
            stored_params = {"target": target, **extra}

        # El id lo genera el dominio, antes de enviar: sirve de clave de
        # idempotencia para reintentar contra el clúster (PROTOCOLO §4.2).
        # Con `Idempotency-Key` el id es DETERMINISTA: reintentar tras perder la respuesta
        # devuelve el mismo job en vez de crear otro (API_REMOTA §7).
        job_id = {"id": str(uuid5(_IDEMPOTENCY_NS, key))} if key else {}
        job = Job(dataset_id=dataset.id, algorithm=chosen, params=stored_params, **job_id)
        try:
            stored = self._jobs.add(job)
        except JobAlreadyExists:
            if key is None:
                raise
            return self._replay(job, key)
        except ClusterUnavailable as error:
            raise SubmissionFailed(str(error), job.id) from error
        # `meta` pone `created_at`: se devuelve su versión para que POST y GET coincidan.
        return stored if stored is not None else job

    def get_job(self, job_id: str) -> Job:
        job = self._jobs.get(job_id)
        if job is None:
            raise JobNotFound(job_id)
        return job

    def list_jobs(self) -> list[Job]:
        return self._jobs.list()

    def _replay(self, job: Job, key: str) -> Job:
        """Misma clave: mismo cuerpo => el job existente; cuerpo distinto => conflicto."""
        try:
            existing = self._jobs.get(job.id)
        except ClusterUnavailable as error:
            raise SubmissionFailed(str(error), job.id) from error
        same = (
            existing is not None
            and existing.dataset_id == job.dataset_id
            and existing.algorithm == job.algorithm
            and existing.params == job.params
        )
        if not same:
            raise IdempotencyKeyConflict(key)
        return existing
