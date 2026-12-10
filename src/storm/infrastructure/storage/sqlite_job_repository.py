from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker

from storm.application.interfaces.job_repository import (
    JobAlreadyExists,
    JobRepository,
)
from storm.domain.job import Algorithm, Job, JobErrorCode, JobStatus
from storm.infrastructure.storage.tables import JobRow


def _code_value(job: Job) -> str | None:
    return job.error_code.value if job.error_code else None


def _to_row(job: Job) -> JobRow:
    return JobRow(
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
        error_code=_code_value(job),
    )


def _to_entity(row: JobRow) -> Job:
    return Job(
        id=row.id,
        dataset_id=row.dataset_id,
        algorithm=Algorithm(row.algorithm),
        params=row.params,
        status=JobStatus(row.status),
        created_at=row.created_at,
        started_at=row.started_at,
        finished_at=row.finished_at,
        error=row.error,
        metrics=row.metrics,
        model_id=row.model_id,
        attempt=row.attempt,
        worker=row.worker,
        error_code=JobErrorCode(row.error_code) if row.error_code else None,
    )


class SqliteJobRepository(JobRepository):
    def __init__(self, session_factory: sessionmaker) -> None:
        self._session_factory = session_factory

    def add(self, job: Job) -> None:
        try:
            with self._session_factory() as session:
                session.add(_to_row(job))
                session.commit()
        except IntegrityError:
            raise JobAlreadyExists(job.id) from None

    def get(self, job_id: str) -> Job | None:
        with self._session_factory() as session:
            row = session.get(JobRow, job_id)
            return _to_entity(row) if row else None

    def list(self) -> list[Job]:
        with self._session_factory() as session:
            rows = session.scalars(
                select(JobRow).order_by(JobRow.created_at, JobRow.id)
            ).all()
            return [_to_entity(row) for row in rows]

    def update_if_status(self, job: Job, expected_status: JobStatus) -> bool:
        statement = (
            update(JobRow)
            .where(JobRow.id == job.id, JobRow.status == expected_status.value)
            .values(
                status=job.status.value,
                started_at=job.started_at,
                finished_at=job.finished_at,
                error=job.error,
                metrics=job.metrics,
                model_id=job.model_id,
                attempt=job.attempt,
                worker=job.worker,
                error_code=_code_value(job),
            )
        )
        with self._session_factory() as session:
            result = session.execute(statement)
            session.commit()
            return result.rowcount == 1
