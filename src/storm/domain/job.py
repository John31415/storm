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
    execution_id: str | None = None

    def _transition(self, target: JobStatus, **changes: Any) -> Job:
        if target not in _ALLOWED_TRANSITIONS[self.status]:
            raise InvalidJobTransition(
                f"Transición inválida: {self.status.value} -> {target.value}"
            )
        return replace(self, status=target, **changes)

    def with_execution(self, execution_id: str) -> Job:
        """Asocia la ejecución enviada al executor. El estado no cambia."""
        if self.status != JobStatus.PENDING or self.execution_id is not None:
            raise InvalidJobTransition(
                "Solo un job PENDING sin ejecución puede asociarse a una"
            )
        return replace(self, execution_id=execution_id)

    def start(self) -> Job:
        return self._transition(JobStatus.RUNNING, started_at=_now())

    def succeed(self, model_id: str, metrics: dict[str, Any]) -> Job:
        return self._transition(
            JobStatus.SUCCEEDED,
            finished_at=_now(),
            model_id=model_id,
            metrics=metrics,
        )

    def fail(self, error: str) -> Job:
        return self._transition(JobStatus.FAILED, finished_at=_now(), error=error)
