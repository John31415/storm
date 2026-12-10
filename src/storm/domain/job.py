from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from enum import Enum
from typing import Any
from uuid import uuid4


class Algorithm(str, Enum):
    """Algoritmos soportados. Lista cerrada: nunca código arbitrario."""

    LINEAR_REGRESSION = "linear_regression"
    KMEANS = "kmeans"
    TFIDF_LOGREG = "tfidf_logreg"
    MLP = "mlp"


class JobStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"


class JobErrorCode(str, Enum):
    """Códigos de error estables (PROTOCOLO §8). El texto libre no es contrato."""

    TRAINING_ERROR = "training_error"
    DATASET_UNAVAILABLE = "dataset_unavailable"
    ARTIFACT_UPLOAD_FAILED = "artifact_upload_failed"
    RUNNER_CRASHED = "runner_crashed"
    WORKER_LOST = "worker_lost"
    MAX_ATTEMPTS_EXCEEDED = "max_attempts_exceeded"
    SUBMISSION_FAILED = "submission_failed"


_ALLOWED_TRANSITIONS: dict[JobStatus, set[JobStatus]] = {
    JobStatus.PENDING: {JobStatus.RUNNING, JobStatus.FAILED},
    JobStatus.RUNNING: {JobStatus.SUCCEEDED, JobStatus.FAILED},
    JobStatus.SUCCEEDED: set(),
    JobStatus.FAILED: set(),
}


class InvalidJobTransition(Exception):
    """Se intentó una transición de estado no permitida."""


def _now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class Job:
    dataset_id: str
    algorithm: Algorithm
    params: dict[str, Any] = field(default_factory=dict)
    id: str = field(default_factory=lambda: str(uuid4()))
    status: JobStatus = JobStatus.PENDING
    created_at: datetime = field(default_factory=_now)
    started_at: datetime | None = None
    finished_at: datetime | None = None
    error: str | None = None
    metrics: dict[str, Any] | None = None
    model_id: str | None = None
    attempt: int = 0  # 0 = nunca asignado; es el token de fencing con job id
    worker: str | None = None  # node_id del último worker asignado
    error_code: JobErrorCode | None = None

    def _transition(self, target: JobStatus, **changes: Any) -> Job:
        if target not in _ALLOWED_TRANSITIONS[self.status]:
            raise InvalidJobTransition(
                f"Transición inválida: {self.status.value} -> {target.value}"
            )
        return replace(self, status=target, **changes)

    def assign(self, worker: str) -> Job:
        """Asigna el job a un worker con un attempt nuevo. El estado no cambia.

        Sirve para la primera asignación y para reasignar tras perder la lease:
        un job RUNNING sigue RUNNING (no existe RUNNING -> PENDING en el contrato v1).
        """
        if self.status not in (JobStatus.PENDING, JobStatus.RUNNING):
            raise InvalidJobTransition("Un job terminado no puede asignarse")
        return replace(self, attempt=self.attempt + 1, worker=worker)

    def start(self, at: datetime | None = None) -> Job:
        return self._transition(JobStatus.RUNNING, started_at=at or _now())

    def succeed(
        self, model_id: str, metrics: dict[str, Any], at: datetime | None = None
    ) -> Job:
        return self._transition(
            JobStatus.SUCCEEDED,
            finished_at=at or _now(),
            model_id=model_id,
            metrics=metrics,
        )

    def fail(
        self,
        error: str,
        at: datetime | None = None,
        error_code: JobErrorCode | None = None,
    ) -> Job:
        return self._transition(
            JobStatus.FAILED,
            finished_at=at or _now(),
            error=error,
            error_code=error_code,
        )
