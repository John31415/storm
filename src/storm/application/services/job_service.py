from __future__ import annotations

from typing import Any

from storm.application.interfaces.executor import (
    ExecutionFailed,
    ExecutionStatus,
    Executor,
    UnknownExecution,
)
from storm.application.interfaces.job_repository import JobRepository
from storm.application.interfaces.model_repository import (
    ModelAlreadyExists,
    ModelRepository,
)
from storm.application.services.dataset_service import DatasetService
from storm.domain.job import Algorithm, Job, JobStatus
from storm.domain.model import Model
from storm.domain.job_params import InvalidParams, validate_params
import re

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

_ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def _strip_ansi(text: str) -> str:
    """Quita secuencias de color de terminal que Ray incluye en sus errores."""
    return _ANSI.sub("", text)


class JobNotFound(Exception):
    """No existe un job con ese id."""


class AlgorithmNotAvailable(ValueError):
    """El algoritmo no existe o aún no tiene tarea de entrenamiento."""


class InvalidJobParams(ValueError):
    """Los parámetros del job no son válidos."""


class SubmissionFailed(Exception):
    """El executor no aceptó la tarea. El job queda FAILED."""

    def __init__(self, message: str, job_id: str) -> None:
        super().__init__(message)
        self.job_id = job_id


class JobService:
    def __init__(
        self,
        jobs: JobRepository,
        models: ModelRepository,
        datasets: DatasetService,
        executor: Executor,
    ) -> None:
        self._jobs = jobs
        self._models = models
        self._datasets = datasets
        self._executor = executor

    # --- creación -------------------------------------------------------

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
        job = Job(dataset_id=dataset.id, algorithm=chosen, params=stored_params)

        self._jobs.add(job)

        payload = {
            "job_id": job.id,
            "dataset_path": dataset.path,
            "target": target,
            "params": extra,
        }
        try:
            execution_id = self._executor.submit(chosen.value, payload)
        except Exception as error:
            reason = _strip_ansi(str(error))
            failed = job.fail(f"No se pudo enviar a ejecución: {reason}")
            self._jobs.update_if_status(failed, JobStatus.PENDING)
            raise SubmissionFailed(reason, job.id) from error

        linked = job.with_execution(execution_id)
        if self._jobs.update_if_status(linked, JobStatus.PENDING):
            return linked
        return self._jobs.get(job.id) or linked

    # --- consulta con sincronización perezosa -----------------------------

    def get_job(self, job_id: str) -> Job:
        job = self._jobs.get(job_id)
        if job is None:
            raise JobNotFound(job_id)
        return self._sync(job)

    def list_jobs(self) -> list[Job]:
        return [self._sync(job) for job in self._jobs.list()]

    # --- sincronización ---------------------------------------------------

    def _sync(self, job: Job) -> Job:
        if job.status in (JobStatus.SUCCEEDED, JobStatus.FAILED):
            return job
        if job.execution_id is None:
            return job

        try:
            status = self._executor.get_status(job.execution_id)
        except UnknownExecution:
            lost = self._started(job).fail(
                "Ejecución perdida: el executor no la reconoce"
            )
            return self._apply(job, lost)

        if status == ExecutionStatus.QUEUED:
            return job  # sigue PENDING; un job ya RUNNING no retrocede

        if status == ExecutionStatus.RUNNING:
            if job.status == JobStatus.PENDING:
                return self._apply(job, job.start())
            return job

        if status == ExecutionStatus.FAILED:
            reason = "La ejecución falló"
            try:
                self._executor.get_result(job.execution_id)
            except ExecutionFailed as error:
                reason = _strip_ansi(str(error))
            return self._apply(job, self._started(job).fail(reason))

        result = self._executor.get_result(job.execution_id)
        model = self._ensure_model(job, result)
        done = self._started(job).succeed(model.id, result["metrics"])
        return self._apply(job, done)

    @staticmethod
    def _started(job: Job) -> Job:
        return job.start() if job.status == JobStatus.PENDING else job

    def _apply(self, old: Job, new: Job) -> Job:
        """Compare-and-set; si otro componente ya cambió el estado, gana el de la BD."""
        if self._jobs.update_if_status(new, old.status):
            return new
        return self._jobs.get(old.id) or old

    def _ensure_model(self, job: Job, result: dict[str, Any]) -> Model:
        existing = self._models.get_by_job_id(job.id)
        if existing is not None:
            return existing
        dataset = self._datasets.get(job.dataset_id)
        name = f"{dataset.name}-{job.algorithm.value}"
        try:
            return self._models.create(
                name=name,
                job_id=job.id,
                artifact_path=result["artifact_key"],
                metrics=result["metrics"],
            )
        except ModelAlreadyExists:
            model = self._models.get_by_job_id(job.id)
            assert model is not None
            return model
