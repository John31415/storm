from __future__ import annotations

from typing import Any

from storm.application.interfaces.cluster import ClusterUnavailable
from storm.application.interfaces.job_repository import JobRepository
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
    ) -> Job:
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
        job = Job(dataset_id=dataset.id, algorithm=chosen, params=stored_params)
        try:
            self._jobs.add(job)
        except ClusterUnavailable as error:
            raise SubmissionFailed(str(error), job.id) from error
        return job

    def get_job(self, job_id: str) -> Job:
        job = self._jobs.get(job_id)
        if job is None:
            raise JobNotFound(job_id)
        return job

    def list_jobs(self) -> list[Job]:
        return self._jobs.list()
