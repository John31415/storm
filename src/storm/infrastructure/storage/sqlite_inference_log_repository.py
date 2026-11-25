from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.orm import sessionmaker

from storm.application.interfaces.inference_log_repository import (
    InferenceLogRepository,
)
from storm.domain.inference_log import InferenceLog
from storm.infrastructure.storage.tables import InferenceLogRow


class SqliteInferenceLogRepository(InferenceLogRepository):
    def __init__(self, session_factory: sessionmaker) -> None:
        self._session_factory = session_factory

    def add(self, log: InferenceLog) -> None:
        with self._session_factory() as session:
            session.add(
                InferenceLogRow(
                    id=log.id,
                    model_id=log.model_id,
                    latency_ms=log.latency_ms,
                    success=log.success,
                    created_at=log.created_at,
                )
            )
            session.commit()

    def list(self) -> list[InferenceLog]:
        with self._session_factory() as session:
            rows = session.scalars(
                select(InferenceLogRow).order_by(
                    InferenceLogRow.created_at, InferenceLogRow.id
                )
            ).all()
            return [
                InferenceLog(
                    id=r.id,
                    model_id=r.model_id,
                    latency_ms=r.latency_ms,
                    success=r.success,
                    created_at=r.created_at,
                )
                for r in rows
            ]
