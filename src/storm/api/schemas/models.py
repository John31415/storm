from datetime import datetime
from typing import Any

from pydantic import BaseModel

from storm.application.services.model_service import ModelView


class ModelResponse(BaseModel):
    id: str
    name: str
    version: int
    algorithm: str | None
    job_id: str
    metrics: dict[str, Any]
    created_at: datetime
    is_active: bool

    @classmethod
    def from_view(cls, view: ModelView) -> "ModelResponse":
        model = view.model
        return cls(
            id=model.id,
            name=model.name,
            version=model.version,
            algorithm=view.algorithm.value if view.algorithm else None,
            job_id=model.job_id,
            metrics=model.metrics,
            created_at=model.created_at,
            is_active=model.is_active,
        )
