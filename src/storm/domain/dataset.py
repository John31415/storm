from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from uuid import uuid4


class DatasetFormat(str, Enum):
    CSV = "csv"
    JSONL = "jsonl"


def _now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class Dataset:
    name: str
    path: str
    format: DatasetFormat
    size_bytes: int
    id: str = field(default_factory=lambda: str(uuid4()))
    created_at: datetime = field(default_factory=_now)
    # Réplicas en `store` (PROTOCOLO §12.2). Vacíos = registro por ruta (sin blob).
    checksum: str | None = None
    blob_key: str | None = None
    replicas: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ValueError("El nombre del dataset no puede estar vacío")
        if self.size_bytes < 0:
            raise ValueError("size_bytes no puede ser negativo")
