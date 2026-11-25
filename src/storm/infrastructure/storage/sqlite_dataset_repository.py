from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker

from storm.application.interfaces.dataset_repository import (
    DatasetAlreadyExists,
    DatasetRepository,
)
from storm.domain.dataset import Dataset, DatasetFormat
from storm.infrastructure.storage.tables import DatasetRow


def _to_row(dataset: Dataset) -> DatasetRow:
    return DatasetRow(
        id=dataset.id,
        name=dataset.name,
        path=dataset.path,
        format=dataset.format.value,
        size_bytes=dataset.size_bytes,
        created_at=dataset.created_at,
    )


def _to_entity(row: DatasetRow) -> Dataset:
    return Dataset(
        id=row.id,
        name=row.name,
        path=row.path,
        format=DatasetFormat(row.format),
        size_bytes=row.size_bytes,
        created_at=row.created_at,
    )


class SqliteDatasetRepository(DatasetRepository):
    def __init__(self, session_factory: sessionmaker) -> None:
        self._session_factory = session_factory

    def add(self, dataset: Dataset) -> None:
        try:
            with self._session_factory() as session:
                session.add(_to_row(dataset))
                session.commit()
        except IntegrityError:
            raise DatasetAlreadyExists(dataset.name) from None

    def get(self, dataset_id: str) -> Dataset | None:
        with self._session_factory() as session:
            row = session.get(DatasetRow, dataset_id)
            return _to_entity(row) if row else None

    def get_by_name(self, name: str) -> Dataset | None:
        with self._session_factory() as session:
            row = session.scalars(
                select(DatasetRow).where(DatasetRow.name == name)
            ).first()
            return _to_entity(row) if row else None

    def list(self) -> list[Dataset]:
        with self._session_factory() as session:
            rows = session.scalars(
                select(DatasetRow).order_by(DatasetRow.created_at, DatasetRow.id)
            ).all()
            return [_to_entity(row) for row in rows]
