from __future__ import annotations

from typing import Any

from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from storm.application.interfaces.model_repository import (
    ModelAlreadyExists,
    ModelNotFound,
    ModelRepository,
)
from storm.domain.model import Model
from storm.infrastructure.storage.tables import ModelRow

_MAX_CREATE_ATTEMPTS = 3


def _to_entity(row: ModelRow) -> Model:
    return Model(
        id=row.id,
        name=row.name,
        version=row.version,
        job_id=row.job_id,
        artifact_path=row.artifact_path,
        metrics=row.metrics,
        created_at=row.created_at,
        is_active=row.is_active,
    )


def _to_row(model: Model) -> ModelRow:
    return ModelRow(
        id=model.id,
        name=model.name,
        version=model.version,
        job_id=model.job_id,
        artifact_path=model.artifact_path,
        metrics=model.metrics,
        created_at=model.created_at,
        is_active=model.is_active,
    )


class SqliteModelRepository(ModelRepository):
    def __init__(self, session_factory: sessionmaker) -> None:
        self._session_factory = session_factory

    def create(
        self,
        name: str,
        job_id: str,
        artifact_path: str,
        metrics: dict[str, Any],
    ) -> Model:
        for attempt in range(_MAX_CREATE_ATTEMPTS):
            try:
                with self._session_factory() as session:
                    if session.scalars(
                        select(ModelRow).where(ModelRow.job_id == job_id)
                    ).first():
                        raise ModelAlreadyExists(job_id)

                    last = session.scalar(
                        select(func.max(ModelRow.version)).where(ModelRow.name == name)
                    )
                    model = Model(
                        name=name,
                        version=(last or 0) + 1,
                        job_id=job_id,
                        artifact_path=artifact_path,
                        metrics=metrics,
                        is_active=True,
                    )
                    # Desactivar antes de insertar: el índice parcial no admite dos activos.
                    session.execute(
                        update(ModelRow)
                        .where(ModelRow.name == name, ModelRow.is_active.is_(True))
                        .values(is_active=False)
                    )
                    session.add(_to_row(model))
                    session.commit()
                    return model
            except IntegrityError:
                if attempt == _MAX_CREATE_ATTEMPTS - 1:
                    raise
        raise AssertionError("unreachable")

    def get(self, model_id: str) -> Model | None:
        with self._session_factory() as session:
            row = session.get(ModelRow, model_id)
            return _to_entity(row) if row else None

    def get_by_job_id(self, job_id: str) -> Model | None:
        with self._session_factory() as session:
            row = session.scalars(
                select(ModelRow).where(ModelRow.job_id == job_id)
            ).first()
            return _to_entity(row) if row else None

    def list(self) -> list[Model]:
        with self._session_factory() as session:
            rows = session.scalars(
                select(ModelRow).order_by(ModelRow.created_at, ModelRow.id)
            ).all()
            return [_to_entity(row) for row in rows]

    def list_by_name(self, name: str) -> list[Model]:
        with self._session_factory() as session:
            rows = session.scalars(
                select(ModelRow).where(ModelRow.name == name).order_by(ModelRow.version)
            ).all()
            return [_to_entity(row) for row in rows]

    def get_active(self, name: str) -> Model | None:
        with self._session_factory() as session:
            row = session.scalars(
                select(ModelRow).where(
                    ModelRow.name == name, ModelRow.is_active.is_(True)
                )
            ).first()
            return _to_entity(row) if row else None

    def set_active(self, name: str, model_id: str) -> Model:
        with self._session_factory() as session:
            return self._set_active(session, name, model_id)

    @staticmethod
    def _set_active(session: Session, name: str, model_id: str) -> Model:
        row = session.get(ModelRow, model_id)
        if row is None or row.name != name:
            raise ModelNotFound(model_id)
        # Desactivar primero el activo actual; luego activar el elegido.
        session.execute(
            update(ModelRow)
            .where(ModelRow.name == name, ModelRow.is_active.is_(True))
            .values(is_active=False)
        )
        session.execute(
            update(ModelRow).where(ModelRow.id == model_id).values(is_active=True)
        )
        session.commit()
        session.refresh(row)
        return _to_entity(row)
