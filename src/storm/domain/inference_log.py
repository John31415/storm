from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from uuid import uuid4


def _now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class InferenceLog:
    model_id: str
    latency_ms: float
    success: bool
    id: str = field(default_factory=lambda: str(uuid4()))
    created_at: datetime = field(default_factory=_now)

    def __post_init__(self) -> None:
        if self.latency_ms < 0:
            raise ValueError("latency_ms no puede ser negativa")
