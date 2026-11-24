from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4


def _now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class Model:
    name: str
    version: int
    job_id: str
    artifact_path: str
    metrics: dict[str, Any] = field(default_factory=dict)
    id: str = field(default_factory=lambda: str(uuid4()))
    created_at: datetime = field(default_factory=_now)
    is_active: bool = False

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ValueError("El nombre del modelo no puede estar vacío")
        if self.version < 1:
            raise ValueError("La versión debe ser >= 1")

    def activate(self) -> Model:
        return replace(self, is_active=True)

    def deactivate(self) -> Model:
        return replace(self, is_active=False)
