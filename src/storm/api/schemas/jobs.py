from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field

from storm.domain.job import Job


class JobCreate(BaseModel):
    dataset_id: str
    algorithm: str
    target: str | None = None
    params: dict[str, Any] = Field(default_factory=dict)


class JobResponse(BaseModel):
    id: str
    dataset_id: str
    algorithm: str
    params: dict[str, Any]
    status: str
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    error: str | None
    metrics: dict[str, Any] | None
    model_id: str | None
    attempt: int
    worker: str | None
    error_code: str | None

    @classmethod
    def from_entity(cls, job: Job) -> "JobResponse":
        return cls(
            id=job.id,
            dataset_id=job.dataset_id,
            algorithm=job.algorithm.value,
            params=job.params,
            status=job.status.value,
            created_at=job.created_at,
            started_at=job.started_at,
            finished_at=job.finished_at,
            error=job.error,
            metrics=job.metrics,
            model_id=job.model_id,
            attempt=job.attempt,
            worker=job.worker,
            error_code=job.error_code.value if job.error_code else None,
        )
