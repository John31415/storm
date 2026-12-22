from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4


def _now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class ArtifactRef:
    """Artefacto registrado en `meta` por el commit (PROTOCOLO §5.5 y §12.2).

    `checksum` es la fuente de verdad contra la que se verifica toda descarga;
    `replicas` son los `store` que lo tienen según el registro vigente (pista, no garantía).
    """

    key: str
    checksum: str
    size: int
    replicas: tuple[str, ...] = ()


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
    algorithm: str | None = None  # lo devuelve `meta`; None en SQLite/FakeCluster
    artifact: ArtifactRef | None = None  # None en SQLite/FakeCluster

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ValueError("El nombre del modelo no puede estar vacío")
        if self.version < 1:
            raise ValueError("La versión debe ser >= 1")

    def activate(self) -> Model:
        return replace(self, is_active=True)

    def deactivate(self) -> Model:
        return replace(self, is_active=False)
