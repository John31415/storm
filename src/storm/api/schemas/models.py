from datetime import datetime
from typing import Any

from pydantic import BaseModel

from storm.domain.model import Model


class ModelResponse(BaseModel):
    id: str
    name: str
    version: int
    job_id: str
    metrics: dict[str, Any]
    created_at: datetime
    is_active: bool

    @classmethod
    def from_entity(cls, model: Model) -> "ModelResponse":
        return cls(
            id=model.id,
            name=model.name,
            version=model.version,
            job_id=model.job_id,
            metrics=model.metrics,
            created_at=model.created_at,
            is_active=model.is_active,
        )
