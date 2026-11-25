from datetime import datetime

from pydantic import BaseModel, field_validator

from storm.domain.dataset import Dataset


class DatasetCreate(BaseModel):
    name: str
    path: str

    @field_validator("name")
    @classmethod
    def name_not_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("el nombre no puede estar vacío")
        return value


class DatasetResponse(BaseModel):
    id: str
    name: str
    path: str
    format: str
    size_bytes: int
    created_at: datetime

    @classmethod
    def from_entity(cls, dataset: Dataset) -> "DatasetResponse":
        return cls(
            id=dataset.id,
            name=dataset.name,
            path=dataset.path,
            format=dataset.format.value,
            size_bytes=dataset.size_bytes,
            created_at=dataset.created_at,
        )
